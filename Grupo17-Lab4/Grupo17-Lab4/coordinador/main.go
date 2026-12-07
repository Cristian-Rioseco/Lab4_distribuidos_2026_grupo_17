package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"os/signal"

	pb "distrieats/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	nombreCoordinador = "distrieats.consulta.coordinador"
	prefijoDatanode   = "distrieats.almacenamiento."
)

// guarda la sesion sticky del cliente (ultima replica y relojes minimos por pedido)
type sesionCliente struct {
	replica string
	relojes map[string]*pb.RelojVectorial
	expira  time.Time
}

type coordinadorServer struct {
	pb.UnimplementedCoordinadorServer

	miDireccion string
	reportDir   string
	sessionTTL  time.Duration
	grpcTimeout time.Duration
	readTimeout time.Duration

	clienteNS pb.NameServerClient
	mu        sync.Mutex
	sesiones  map[string]*sesionCliente
	rrIndex   int

	// contadores para Reporte.txt
	escriturasAtendidas int64
	lecturasAtendidas   int64
	redireccionesCaida  int64
	rywOK               int64
	rywViolado          int64
	mrOK                int64
	mrViolado           int64
}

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

// se queda con el maximo componente a componente entre dos relojes
func combinarReloj(a, b *pb.RelojVectorial) *pb.RelojVectorial {
	a, b = relojSeguro(a), relojSeguro(b)
	return &pb.RelojVectorial{
		D1: max(a.D1, b.D1),
		D2: max(a.D2, b.D2),
		D3: max(a.D3, b.D3),
	}
}

// consulta las replicas activas en el NameServer y las devuelve ordenadas
func (c *coordinadorServer) listarReplicas() (map[string]string, []string) {
	ctx, cancel := context.WithTimeout(context.Background(), c.grpcTimeout)
	res, err := c.clienteNS.Listar(ctx, &pb.ListarReq{Prefijo: prefijoDatanode})
	cancel()
	if err != nil || res == nil || len(res.GetNombresDirecciones()) == 0 {
		return nil, nil
	}

	replicas := res.GetNombresDirecciones()
	nombres := make([]string, 0, len(replicas))
	for nombre := range replicas {
		nombres = append(nombres, nombre)
	}
	sort.Strings(nombres)
	return replicas, nombres
}

// arma el orden de intentos: si hay replica preferida va primero, el resto por round robin
func (c *coordinadorServer) elegirOrdenReplicas(nombres []string, preferida string) []string {
	c.mu.Lock()
	inicio := c.rrIndex % len(nombres)
	c.rrIndex++
	c.mu.Unlock()

	var orden []string
	if preferida != "" {
		orden = append(orden, preferida)
	}
	for i := 0; i < len(nombres); i++ {
		nombre := nombres[(inicio+i)%len(nombres)]
		if nombre != preferida {
			orden = append(orden, nombre)
		}
	}
	return orden
}

// guarda o renueva la sesion sticky despues de una escritura exitosa
func (c *coordinadorServer) guardarSesion(clienteID, replica, idPedido string, reloj *pb.RelojVectorial) {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.sesiones[clienteID]
	if !ok || time.Now().After(s.expira) {
		s = &sesionCliente{relojes: make(map[string]*pb.RelojVectorial)}
		c.sesiones[clienteID] = s
	}
	s.replica = replica
	s.relojes[idPedido] = combinarReloj(s.relojes[idPedido], reloj)
	s.expira = time.Now().Add(c.sessionTTL)

	log.Printf("[COORDINADOR] Sesion actualizada: %s -> %s | Pedido=%s | Reloj=%s",
		clienteID, replica, idPedido, formatoReloj(s.relojes[idPedido]))
}

// revisa si el cliente tiene sesion vigente y devuelve su replica y reloj minimo para el pedido
func (c *coordinadorServer) buscarSesion(clienteID, idPedido string) (string, *pb.RelojVectorial, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.sesiones[clienteID]
	if !ok {
		return "", nil, false
	}
	if time.Now().After(s.expira) {
		delete(c.sesiones, clienteID)
		return "", nil, false
	}
	return s.replica, relojSeguro(s.relojes[idPedido]), true
}

// RPC para escrituras de los comensales (propina o instruccion de entrega)
func (c *coordinadorServer) ModificarPedido(ctx context.Context, req *pb.EscrituraComensalReq) (*pb.EscrituraComensalRes, error) {
	replicas, nombres := c.listarReplicas()
	if len(nombres) == 0 {
		return &pb.EscrituraComensalRes{Exito: false, Mensaje: "no hay datanodes activos"}, nil
	}

	// si tiene sesion en una replica viva, probamos ahi primero
	preferida := ""
	if repSesion, _, activa := c.buscarSesion(req.GetClienteId(), req.GetIdPedido()); activa {
		if _, viva := replicas[repSesion]; viva {
			preferida = repSesion
		}
	}

	var ultimoMsg string
	huboFalloRed := false

	for _, nombreDN := range c.elegirOrdenReplicas(nombres, preferida) {
		conn, err := grpc.NewClient(replicas[nombreDN], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			huboFalloRed = true
			continue
		}

		ctxDN, cancel := context.WithTimeout(context.Background(), c.grpcTimeout)
		res, errRPC := pb.NewAlmacenamientoClient(conn).EscribirComensal(ctxDN, req)
		cancel()
		conn.Close()

		if errRPC != nil || res == nil {
			huboFalloRed = true
			c.mu.Lock()
			c.redireccionesCaida++
			c.mu.Unlock()
			log.Printf("[COORDINADOR] Fallo escritura en %s (%v), reintentando en otra replica...", nombreDN, errRPC)
			continue
		}

		if !res.GetEncontrado() {
			ultimoMsg = res.GetMensaje()
			continue
		}

		if res.GetExito() {
			c.mu.Lock()
			c.escriturasAtendidas++
			c.mu.Unlock()
			c.guardarSesion(req.GetClienteId(), nombreDN, req.GetIdPedido(), res.GetReloj())
			log.Printf("[COORDINADOR] Escritura OK: Cliente=%s Pedido=%s Replica=%s Reloj=%s",
				req.GetClienteId(), req.GetIdPedido(), nombreDN, formatoReloj(res.GetReloj()))
			return res, nil
		}
		ultimoMsg = res.GetMensaje()
	}

	if huboFalloRed {
		return &pb.EscrituraComensalRes{Exito: false, Mensaje: "error al escribir en las replicas"}, nil
	}
	if ultimoMsg == "" {
		ultimoMsg = "pedido no encontrado"
	}
	return &pb.EscrituraComensalRes{Exito: false, Encontrado: false, Mensaje: ultimoMsg}, nil
}

// RPC para lecturas de comensales (RYW) y paneles (MR)
func (c *coordinadorServer) LeerPedido(ctx context.Context, req *pb.ConsultaPedidoReq) (*pb.ConsultaPedidoRes, error) {
	c.mu.Lock()
	c.lecturasAtendidas++
	c.mu.Unlock()

	minVer := relojSeguro(req.GetVersionMinima())
	repSesion, relojSesion, tieneSesion := c.buscarSesion(req.GetClienteId(), req.GetIdPedido())
	if tieneSesion {
		minVer = combinarReloj(minVer, relojSesion)
	}
	exigeVersion := minVer.D1 > 0 || minVer.D2 > 0 || minVer.D3 > 0

	deadline := time.Now().Add(c.readTimeout)
	contoRedireccion := false

	registrarRedireccion := func(msg string) {
		if !contoRedireccion {
			contoRedireccion = true
			c.mu.Lock()
			c.redireccionesCaida++
			c.mu.Unlock()
			log.Printf("[COORDINADOR] [REDIRECCION] %s", msg)
		}
	}

	for {
		replicas, nombres := c.listarReplicas()
		if len(nombres) > 0 {
			preferida := ""
			if tieneSesion {
				if _, viva := replicas[repSesion]; viva {
					preferida = repSesion
				} else {
					registrarRedireccion(fmt.Sprintf("Replica %s caida para %s, redirigiendo lectura de %s",
						repSesion, req.GetClienteId(), req.GetIdPedido()))
				}
			}

			for _, nombreDN := range c.elegirOrdenReplicas(nombres, preferida) {
				conn, err := grpc.NewClient(replicas[nombreDN], grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err != nil {
					registrarRedireccion(fmt.Sprintf("Error conectando con %s para %s", nombreDN, req.GetClienteId()))
					continue
				}

				ctxDN, cancel := context.WithTimeout(context.Background(), c.grpcTimeout)
				res, errRPC := pb.NewAlmacenamientoClient(conn).LeerPedido(ctxDN, &pb.LeerPedidoReq{
					IdPedido:      req.GetIdPedido(),
					VersionMinima: minVer,
				})
				cancel()
				conn.Close()

				if errRPC != nil || res == nil {
					registrarRedireccion(fmt.Sprintf("Replica %s no respondio para %s (%v)", nombreDN, req.GetClienteId(), errRPC))
					continue
				}

				if res.GetEncontrado() && !res.GetVersionInsuficiente() && res.GetPedido() != nil {
					return &pb.ConsultaPedidoRes{
						Exito:      true,
						Encontrado: true,
						Pedido:     res.GetPedido(),
					}, nil
				}

				if res.GetVersionInsuficiente() {
					log.Printf("[COORDINADOR] Replica %s atrasada para %s (exigido=%s), probando otra...",
						nombreDN, req.GetIdPedido(), formatoReloj(minVer))
				}
			}
		}

		// si no pedia version minima y nadie lo tiene, el pedido no existe todavia
		if !exigeVersion {
			return &pb.ConsultaPedidoRes{Exito: false, Encontrado: false, Mensaje: "pedido no encontrado"}, nil
		}

		// si exige version minima, reintentamos hasta el timeout pero nunca devolvemos datos viejos
		if time.Now().After(deadline) {
			log.Printf("[COORDINADOR] Timeout esperando version %s para Pedido=%s (Cliente=%s)",
				formatoReloj(minVer), req.GetIdPedido(), req.GetClienteId())
			return &pb.ConsultaPedidoRes{
				Exito:   false,
				Mensaje: fmt.Sprintf("timeout esperando version %s", formatoReloj(minVer)),
			}, nil
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// le pide a un datanode activo la lista de pedidos disponibles
func (c *coordinadorServer) ListarPedidos(ctx context.Context, req *pb.ListarPedidosReq) (*pb.ListarPedidosRes, error) {
	replicas, nombres := c.listarReplicas()
	if len(nombres) == 0 {
		return &pb.ListarPedidosRes{}, nil
	}

	for _, nombreDN := range c.elegirOrdenReplicas(nombres, "") {
		conn, err := grpc.NewClient(replicas[nombreDN], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		ctxDN, cancel := context.WithTimeout(context.Background(), c.grpcTimeout)
		res, errRPC := pb.NewAlmacenamientoClient(conn).ListarPedidos(ctxDN, req)
		cancel()
		conn.Close()
		if errRPC == nil && res != nil && len(res.GetIdsPedidos()) > 0 {
			return res, nil
		}
	}
	return &pb.ListarPedidosRes{}, nil
}

// recibe los resultados de validacion (RYW / MR) desde comensales y paneles
func (c *coordinadorServer) ReportarValidacion(ctx context.Context, req *pb.ValidacionReq) (*pb.ValidacionRes, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	tipo := strings.ToUpper(strings.TrimSpace(req.GetTipoCliente()))
	if tipo == "COMENSAL" {
		if req.GetOk() {
			c.rywOK++
		} else {
			c.rywViolado++
		}
	} else if tipo == "PANEL" {
		if req.GetOk() {
			c.mrOK++
		} else {
			c.mrViolado++
		}
	}
	return &pb.ValidacionRes{Registrado: true}, nil
}

// escribe el archivo Reporte.txt con las metricas acumuladas
func (c *coordinadorServer) guardarReporte() error {
	c.mu.Lock()
	texto := fmt.Sprintf(
		"Reporte de ejecucion - Coordinador\n"+
			"Fecha: %s\n\n"+
			"Escrituras atendidas: %d\n"+
			"Lecturas atendidas: %d\n"+
			"Redirecciones por caida de replicas: %d\n\n"+
			"Validaciones Read Your Writes (Comensales):\n"+
			"  RYW OK: %d\n"+
			"  RYW VIOLADO: %d\n\n"+
			"Validaciones Monotonic Reads (Paneles):\n"+
			"  MR OK: %d\n"+
			"  MR VIOLADO: %d\n",
		time.Now().Format("2006-01-02 15:04:05"),
		c.escriturasAtendidas,
		c.lecturasAtendidas,
		c.redireccionesCaida,
		c.rywOK,
		c.rywViolado,
		c.mrOK,
		c.mrViolado,
	)
	c.mu.Unlock()

	if err := os.MkdirAll(c.reportDir, 0755); err != nil {
		return err
	}
	return os.WriteFile(c.reportDir+"/Reporte.txt", []byte(texto), 0644)
}

// el main
func main() {
	puerto := getEnv("COORDINADOR_PORT", "50080")
	hostAnunciado := getEnv("COORDINADOR_HOST", "localhost")
	miDireccion := fmt.Sprintf("%s:%s", hostAnunciado, puerto)
	nsAddr := getEnv("NAMESERVER_ADDR", "localhost:50050")
	reportDir := getEnv("REPORT_DIR", "/data")

	ttlSeg, err := strconv.Atoi(getEnv("SESSION_TTL_SEG", "60"))
	if err != nil || ttlSeg <= 0 {
		ttlSeg = 60
	}
	readTimeoutMs, err := strconv.Atoi(getEnv("READ_TIMEOUT_MS", "15000"))
	if err != nil || readTimeoutMs <= 0 {
		readTimeoutMs = 15000
	}
	grpcTimeoutMs, err := strconv.Atoi(getEnv("GRPC_TIMEOUT_MS", "3000"))
	if err != nil || grpcTimeoutMs <= 0 {
		grpcTimeoutMs = 3000
	}

	// conectar al NameServer
	connNS, err := grpc.NewClient(nsAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("[COORDINADOR] Error preparando cliente NameServer: %v", err)
	}
	defer connNS.Close()
	clienteNS := pb.NewNameServerClient(connNS)

	c := &coordinadorServer{
		miDireccion: miDireccion,
		reportDir:   reportDir,
		sessionTTL:  time.Duration(ttlSeg) * time.Second,
		grpcTimeout: time.Duration(grpcTimeoutMs) * time.Millisecond,
		readTimeout: time.Duration(readTimeoutMs) * time.Millisecond,
		clienteNS:   clienteNS,
		sesiones:    make(map[string]*sesionCliente),
	}

	// registro inicial en NameServer con reintentos
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		res, err := clienteNS.Registrar(ctx, &pb.RegistroReq{
			Nombre:    nombreCoordinador,
			Direccion: miDireccion,
		})
		cancel()
		if err == nil && res != nil && res.GetExito() {
			log.Printf("[COORDINADOR] Registrado en NameServer como '%s' -> %s", nombreCoordinador, miDireccion)
			break
		}
		log.Printf("[COORDINADOR] Esperando al NameServer (%s)...", nsAddr)
		time.Sleep(2 * time.Second)
	}

	// goroutine de heartbeats al NameServer
	go func() {
		for {
			time.Sleep(3 * time.Second)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			res, err := clienteNS.RenovarLease(ctx, &pb.HeartbeatReq{Nombre: nombreCoordinador})
			cancel()
			if err != nil || res == nil || !res.GetRenovado() {
				ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
				_, _ = clienteNS.Registrar(ctx2, &pb.RegistroReq{
					Nombre:    nombreCoordinador,
					Direccion: miDireccion,
				})
				cancel2()
			}
		}
	}()

	// levantar servidor gRPC
	lis, err := net.Listen("tcp", ":"+puerto)
	if err != nil {
		log.Fatalf("[COORDINADOR] Error al escuchar en puerto %s: %v", puerto, err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterCoordinadorServer(grpcServer, c)

	go func() {
		log.Printf("[COORDINADOR] Escuchando peticiones gRPC en %s...", miDireccion)
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("[COORDINADOR] Servidor gRPC detenido: %v", err)
		}
	}()

	// exportar Reporte.txt periodicamente
	go func() {
		for {
			time.Sleep(5 * time.Second)
			_ = c.guardarReporte()
		}
	}()

	// esperar señal de cierre para guardar el reporte final
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh)
	for sig := range sigCh {
		if sig == os.Interrupt || sig.String() == "terminated" || sig.String() == "interrupt" {
			log.Printf("[COORDINADOR] Señal %v recibida, guardando Reporte.txt final...", sig)
			break
		}
	}

	if err := c.guardarReporte(); err != nil {
		log.Printf("[COORDINADOR] Error guardando Reporte.txt: %v", err)
	} else {
		log.Printf("[COORDINADOR] Reporte final guardado en %s/Reporte.txt", c.reportDir)
	}
	grpcServer.GracefulStop()
}
