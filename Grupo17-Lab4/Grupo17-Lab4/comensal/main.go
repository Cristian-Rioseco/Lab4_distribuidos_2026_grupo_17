package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"time"

	pb "distrieats/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const nombreCoordinador = "distrieats.consulta.coordinador"

// saca la variable de entorno o usa un default si no existe
func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

// evita panics si llega un reloj en nil
func relojSeguro(r *pb.RelojVectorial) *pb.RelojVectorial {
	if r == nil {
		return &pb.RelojVectorial{}
	}
	return &pb.RelojVectorial{D1: r.GetD1(), D2: r.GetD2(), D3: r.GetD3()}
}

func formatoReloj(r *pb.RelojVectorial) string {
	r = relojSeguro(r)
	return fmt.Sprintf("[%d,%d,%d]", r.D1, r.D2, r.D3)
}

// verifica si el reloj "a" es igual o posterior a "b" en las 3 componentes
func mayorOIgual(a, b *pb.RelojVectorial) bool {
	a, b = relojSeguro(a), relojSeguro(b)
	return a.D1 >= b.D1 && a.D2 >= b.D2 && a.D3 >= b.D3
}

func relojesIguales(a, b *pb.RelojVectorial) bool {
	a, b = relojSeguro(a), relojSeguro(b)
	return a.D1 == b.D1 && a.D2 == b.D2 && a.D3 == b.D3
}

// resuelve la direccion del Coordinador en el NameServer y abre el cliente gRPC (con reintentos)
func conectarCoordinador(nsAddr string, id int) (*grpc.ClientConn, pb.CoordinadorClient) {
	for {
		connNS, err := grpc.NewClient(nsAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			res, errRes := pb.NewNameServerClient(connNS).Resolver(ctx, &pb.ResolverReq{Nombre: nombreCoordinador})
			cancel()
			connNS.Close()

			if errRes == nil && res != nil && res.GetEncontrado() && res.GetDireccion() != "" {
				connCoord, errDial := grpc.NewClient(res.GetDireccion(), grpc.WithTransportCredentials(insecure.NewCredentials()))
				if errDial == nil {
					log.Printf("[COMENSAL-%d] Conectado al Coordinador en %s", id, res.GetDireccion())
					return connCoord, pb.NewCoordinadorClient(connCoord)
				}
			}
		}
		log.Printf("[COMENSAL-%d] Esperando al Coordinador en NameServer (%s)...", id, nsAddr)
		time.Sleep(3 * time.Second)
	}
}

func main() {
	id, err := strconv.Atoi(getEnv("COMENSAL_ID", "1"))
	if err != nil || id <= 0 {
		id = 1
	}
	nsAddr := getEnv("NAMESERVER_ADDR", "localhost:50050")

	intervaloSeg, err := strconv.Atoi(getEnv("INTERVALO_CICLO_SEG", "4"))
	if err != nil || intervaloSeg <= 0 {
		intervaloSeg = 4
	}
	limitePool, err := strconv.Atoi(getEnv("POOL_PEDIDOS", "15"))
	if err != nil || limitePool <= 0 {
		limitePool = 15
	}
	timeoutMs, err := strconv.Atoi(getEnv("GRPC_TIMEOUT_MS", "20000"))
	if err != nil || timeoutMs <= 0 {
		timeoutMs = 20000
	}
	maxReintentos, err := strconv.Atoi(getEnv("MAX_REINTENTOS", "3"))
	if err != nil || maxReintentos <= 0 {
		maxReintentos = 3
	}

	clienteID := fmt.Sprintf("comensal-%d", id)
	timeoutRPC := time.Duration(timeoutMs) * time.Millisecond

	instrucciones := []string{
		"Dejar en conserjeria",
		"Tocar timbre del porton",
		"Llamar al llegar",
		"Entregar en mano",
		"Sin cubiertos por favor",
	}
	propinas := []int64{500, 1000, 1500, 2000, 3000}

	connCoord, coord := conectarCoordinador(nsAddr, id)
	defer connCoord.Close()

	var rywOK, rywViolado int64
	seq := 0

	log.Printf("[COMENSAL-%d] Iniciando ciclo RYW cada %ds (pool=%d)", id, intervaloSeg, limitePool)

	for {
		// Pedir lista de pedidos reales existentes al Coordinador
		ctxList, cancelList := context.WithTimeout(context.Background(), timeoutRPC)
		resLista, err := coord.ListarPedidos(ctxList, &pb.ListarPedidosReq{Limite: int32(limitePool)})
		cancelList()

		if err != nil || resLista == nil || len(resLista.GetIdsPedidos()) == 0 {
			log.Printf("[COMENSAL-%d] Aun no hay pedidos disponibles en las replicas. Esperando...", id)
			time.Sleep(time.Duration(intervaloSeg) * time.Second)
			continue
		}

		ids := resLista.GetIdsPedidos()
		idPedido := ids[rand.Intn(len(ids))]

		// Lectura inicial del pedido
		ctxIni, cancelIni := context.WithTimeout(context.Background(), timeoutRPC)
		resIni, err := coord.LeerPedido(ctxIni, &pb.ConsultaPedidoReq{
			ClienteId: clienteID,
			IdPedido:  idPedido,
		})
		cancelIni()

		if err != nil || resIni == nil || !resIni.GetExito() || !resIni.GetEncontrado() {
			log.Printf("[COMENSAL-%d] No se pudo leer pedido inicial %s (%v). Probando en siguiente ciclo...", id, idPedido, err)
			time.Sleep(time.Duration(intervaloSeg) * time.Second)
			continue
		}

		log.Printf("[COMENSAL-%d] Lectura inicial Pedido=%s | Estado=%s | Reloj=%s",
			id, idPedido, resIni.GetPedido().GetEstado(), formatoReloj(resIni.GetPedido().GetReloj()))

		// Escritura idempotente (alternando instruccion y propina, reintentando con el mismo request_id si falla)
		seq++
		requestID := fmt.Sprintf("%s-req-%d-%d", clienteID, time.Now().UnixNano(), seq)
		modificarInstr := (seq%2 == 1)
		nuevaInstr := instrucciones[rand.Intn(len(instrucciones))]
		nuevaPropina := propinas[rand.Intn(len(propinas))]

		reqEsc := &pb.EscrituraComensalReq{
			IdPedido:              idPedido,
			RequestId:             requestID,
			ClienteId:             clienteID,
			ActualizarInstruccion: modificarInstr,
			InstruccionEntrega:    nuevaInstr,
			ActualizarPropina:     !modificarInstr,
			Propina:               nuevaPropina,
		}

		var resEsc *pb.EscrituraComensalRes
		escrituraOK := false
		for intento := 1; intento <= maxReintentos; intento++ {
			ctxEsc, cancelEsc := context.WithTimeout(context.Background(), timeoutRPC)
			res, errEsc := coord.ModificarPedido(ctxEsc, reqEsc)
			cancelEsc()

			if errEsc == nil && res != nil && res.GetExito() {
				resEsc = res
				escrituraOK = true
				break
			}
			log.Printf("[COMENSAL-%d] Intento %d/%d fallido al escribir ReqID=%s en %s (err=%v). Reintentando con mismo request_id...",
				id, intento, maxReintentos, requestID, idPedido, errEsc)
			time.Sleep(1 * time.Second)
		}

		if !escrituraOK {
			log.Printf("[COMENSAL-%d] No se logro confirmar escritura %s tras %d intentos.", id, requestID, maxReintentos)
			time.Sleep(time.Duration(intervaloSeg) * time.Second)
			continue
		}

		relojEscrito := relojSeguro(resEsc.GetReloj())
		if modificarInstr {
			log.Printf("[COMENSAL-%d] Escritura OK ReqID=%s | Pedido=%s | Instruccion='%s' | Reloj=%s",
				id, requestID, idPedido, nuevaInstr, formatoReloj(relojEscrito))
		} else {
			log.Printf("[COMENSAL-%d] Escritura OK ReqID=%s | Pedido=%s | Propina=%d | Reloj=%s",
				id, requestID, idPedido, nuevaPropina, formatoReloj(relojEscrito))
		}

		// Lectura inmediata de confirmacion (sin VersionMinima: el Coordinador impone RYW por sesion)
		ctxConf, cancelConf := context.WithTimeout(context.Background(), timeoutRPC)
		resConf, errConf := coord.LeerPedido(ctxConf, &pb.ConsultaPedidoReq{
			ClienteId: clienteID,
			IdPedido:  idPedido,
		})
		cancelConf()

		if errConf != nil || resConf == nil || !resConf.GetExito() || resConf.GetPedido() == nil {
			log.Printf("[COMENSAL-%d] Error/Timeout en lectura de confirmacion para %s (err=%v, msg=%s). No se recibio version antigua.",
				id, idPedido, errConf, resConf.GetMensaje())
			time.Sleep(time.Duration(intervaloSeg) * time.Second)
			continue
		}

		// Validacion Read Your Writes (reloj >= escrito; y si el reloj es el mismo, el valor debe coincidir exacto)
		leido := resConf.GetPedido()
		relojLeido := relojSeguro(leido.GetReloj())

		ok := mayorOIgual(relojLeido, relojEscrito)
		if ok && relojesIguales(relojLeido, relojEscrito) {
			if modificarInstr && leido.GetInstruccionEntrega() != nuevaInstr {
				ok = false
			}
			if !modificarInstr && leido.GetPropina() != nuevaPropina {
				ok = false
			}
		}

		if ok {
			rywOK++
			log.Printf("[COMENSAL-%d] RYW OK | Pedido=%s | Escrito=%s -> Leido=%s | Instr='%s' Propina=%d | Totales(OK=%d, VIOLADO=%d)",
				id, idPedido, formatoReloj(relojEscrito), formatoReloj(relojLeido),
				leido.GetInstruccionEntrega(), leido.GetPropina(), rywOK, rywViolado)
		} else {
			rywViolado++
			log.Printf("[COMENSAL-%d] RYW VIOLADO | Pedido=%s | Escrito=%s -> Leido=%s | Totales(OK=%d, VIOLADO=%d)",
				id, idPedido, formatoReloj(relojEscrito), formatoReloj(relojLeido), rywOK, rywViolado)
		}

		// Avisar al Coordinador para que quede registrado en Reporte.txt
		ctxRep, cancelRep := context.WithTimeout(context.Background(), 3*time.Second)
		_, _ = coord.ReportarValidacion(ctxRep, &pb.ValidacionReq{
			TipoCliente: "COMENSAL",
			Ok:          ok,
		})
		cancelRep()

		time.Sleep(time.Duration(intervaloSeg) * time.Second)
	}
}
