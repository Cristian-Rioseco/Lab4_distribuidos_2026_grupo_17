package main

import (
	"context"
	"fmt"
	"log"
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
					log.Printf("[PANEL-%d] Conectado al Coordinador en %s", id, res.GetDireccion())
					return connCoord, pb.NewCoordinadorClient(connCoord)
				}
			}
		}
		log.Printf("[PANEL-%d] Esperando al Coordinador en NameServer (%s)...", id, nsAddr)
		time.Sleep(3 * time.Second)
	}
}

func main() {
	id, err := strconv.Atoi(getEnv("PANEL_ID", "1"))
	if err != nil || id <= 0 {
		id = 1
	}
	nsAddr := getEnv("NAMESERVER_ADDR", "localhost:50050")

	cantPedidos, err := strconv.Atoi(getEnv("CANTIDAD_PEDIDOS", "8"))
	if err != nil || cantPedidos <= 0 {
		cantPedidos = 8
	}
	intervaloSeg, err := strconv.Atoi(getEnv("INTERVALO_CONSULTA_SEG", "3"))
	if err != nil || intervaloSeg <= 0 {
		intervaloSeg = 3
	}
	timeoutMs, err := strconv.Atoi(getEnv("GRPC_TIMEOUT_MS", "20000"))
	if err != nil || timeoutMs <= 0 {
		timeoutMs = 20000
	}

	clienteID := fmt.Sprintf("panel-%d", id)
	timeoutRPC := time.Duration(timeoutMs) * time.Millisecond

	connCoord, coord := conectarCoordinador(nsAddr, id)
	defer connCoord.Close()

	// mapa local con la ultima version vista de cada pedido
	versionesVistas := make(map[string]*pb.RelojVectorial)
	var pedidosSeguidos []string
	var mrOK, mrViolado int64

	log.Printf("[PANEL-%d] Iniciando monitoreo Monotonic Reads (pedidos=%d, intervalo=%ds)", id, cantPedidos, intervaloSeg)

	for {
		// completar la lista de pedidos a seguir si aun faltan
		if len(pedidosSeguidos) < cantPedidos {
			ctxList, cancelList := context.WithTimeout(context.Background(), timeoutRPC)
			resLista, err := coord.ListarPedidos(ctxList, &pb.ListarPedidosReq{Limite: int32(cantPedidos * 2)})
			cancelList()

			if err == nil && resLista != nil {
				for _, idPed := range resLista.GetIdsPedidos() {
					if len(pedidosSeguidos) >= cantPedidos {
						break
					}
					if _, existe := versionesVistas[idPed]; !existe {
						versionesVistas[idPed] = &pb.RelojVectorial{}
						pedidosSeguidos = append(pedidosSeguidos, idPed)
					}
				}
			}
		}

		if len(pedidosSeguidos) == 0 {
			log.Printf("[PANEL-%d] Aun no hay pedidos para monitorear. Esperando...", id)
			time.Sleep(time.Duration(intervaloSeg) * time.Second)
			continue
		}

		// consultar cada pedido enviando siempre la ultima version vista
		for _, idPed := range pedidosSeguidos {
			ultimaVista := versionesVistas[idPed]

			ctx, cancel := context.WithTimeout(context.Background(), timeoutRPC)
			res, err := coord.LeerPedido(ctx, &pb.ConsultaPedidoReq{
				ClienteId:     clienteID,
				IdPedido:      idPed,
				VersionMinima: ultimaVista,
			})
			cancel()

			if err != nil || res == nil || !res.GetExito() || res.GetPedido() == nil {
				log.Printf("[PANEL-%d] Consulta sin respuesta/timeout para Pedido=%s (min=%s, err=%v)",
					id, idPed, formatoReloj(ultimaVista), err)
				continue
			}

			relojRecibido := relojSeguro(res.GetPedido().GetReloj())
			ok := mayorOIgual(relojRecibido, ultimaVista)

			if ok {
				mrOK++
				versionesVistas[idPed] = relojRecibido
				log.Printf("[PANEL-%d] MR OK | Pedido=%s | Estado=%s | Reloj: %s -> %s | Totales(OK=%d, VIOLADO=%d)",
					id, idPed, res.GetPedido().GetEstado(), formatoReloj(ultimaVista), formatoReloj(relojRecibido), mrOK, mrViolado)
			} else {
				mrViolado++
				log.Printf("[PANEL-%d] MR VIOLADO | Pedido=%s | Esperado>=%s pero llego %s | Totales(OK=%d, VIOLADO=%d)",
					id, idPed, formatoReloj(ultimaVista), formatoReloj(relojRecibido), mrOK, mrViolado)
			}

			// reportar resultado al Coordinador para Reporte.txt
			ctxRep, cancelRep := context.WithTimeout(context.Background(), 3*time.Second)
			_, _ = coord.ReportarValidacion(ctxRep, &pb.ValidacionReq{
				TipoCliente: "PANEL",
				Ok:          ok,
			})
			cancelRep()
		}

		time.Sleep(time.Duration(intervaloSeg) * time.Second)
	}
}
