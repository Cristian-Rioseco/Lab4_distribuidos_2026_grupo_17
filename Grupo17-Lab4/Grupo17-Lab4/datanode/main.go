package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "distrieats/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

const prefijoDN = "distrieats.almacenamiento."

// Estructura principal que representa una réplica del Datanode (1, 2 o 3).
// Guarda su configuración, el mapa de pedidos en memoria y los mutex para evitar
// problemas cuando llegan varias peticiones al mismo tiempo.
type Datanode struct {
	pb.UnimplementedAlmacenamientoServer

	id             int32
	nombre, pubDir string
	nsAddr         string
	dataDir        string
	rutaEstado     string
	rutaCSV        string
	gossipInt      time.Duration
	csvInt         time.Duration
	grpcTimeout    time.Duration
	syncWait       time.Duration

	mu      sync.RWMutex
	csvMu   sync.Mutex
	pedidos map[string]*pb.RegistroPedido
	listo   bool
}

// saca la variable de entorno o usa un default si no existe
func getEnv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// saca la variable de entorno entera psoitiva o usa un default si no existe
func getEnvInt(k string, def int) int {
	if v, err := strconv.Atoi(getEnv(k, "")); err == nil && v > 0 {
		return v
	}
	return def
}

// Evita errores devolviendo siempre una copia válida del reloj vectorial [d1, d2, d3].
func relojSeguro(r *pb.RelojVectorial) *pb.RelojVectorial {
	if r == nil {
		return &pb.RelojVectorial{}
	}
	return &pb.RelojVectorial{D1: r.D1, D2: r.D2, D3: r.D3}
}

// Convierte un reloj vectorial a texto
func fmtReloj(r *pb.RelojVectorial) string {
	r = relojSeguro(r)
	return fmt.Sprintf("[%d,%d,%d]", r.D1, r.D2, r.D3)
}

// Suma 1 solo a la componente del reloj que corresponde a esta réplica (D1, D2 o D3).
// Se usa cada vez que ocurre una escritura local en este Datanode.
func incReloj(r *pb.RelojVectorial, id int32) *pb.RelojVectorial {
	n := relojSeguro(r)
	switch id {
	case 1:
		n.D1++
	case 2:
		n.D2++
	case 3:
		n.D3++
	}
	return n
}

// Verifica si el reloj "a" es igual o más nuevo que "b" en las tres componentes.
// Sirve para comprobar si una lectura cumple con la versión mínima exigida (RYW y Monotonic Reads).
func mayorOIgual(a, b *pb.RelojVectorial) bool {
	a, b = relojSeguro(a), relojSeguro(b)
	return a.D1 >= b.D1 && a.D2 >= b.D2 && a.D3 >= b.D3
}

// Compara dos relojes vectoriales para detectar su relación causal:
// devuelve 0 si son iguales, -1 si el remoto es más nuevo, 1 si el local es más nuevo,
// y 2 si son concurrentes (hubo escrituras en paralelo en distintas réplicas = conflicto).
func cmpReloj(local, remoto *pb.RelojVectorial) int {
	l, r := relojSeguro(local), relojSeguro(remoto)
	if l.D1 == r.D1 && l.D2 == r.D2 && l.D3 == r.D3 {
		return 0
	}
	if mayorOIgual(r, l) {
		return -1
	}
	if mayorOIgual(l, r) {
		return 1
	}
	return 2
}

// Combina dos relojes vectoriales tomando el máximo componente a componente.
// Se usa al resolver un conflicto para que la versión resultante domine causalmente a ambas.
func mergeReloj(a, b *pb.RelojVectorial) *pb.RelojVectorial {
	a, b = relojSeguro(a), relojSeguro(b)
	return &pb.RelojVectorial{D1: max(a.D1, b.D1), D2: max(a.D2, b.D2), D3: max(a.D3, b.D3)}
}

// Crea una copia independiente en memoria de un pedido para poder devolverlo o enviarlo por red
// sin riesgo de que otra goroutine lo modifique al mismo tiempo.
func clonar(r *pb.RegistroPedido) *pb.RegistroPedido {
	return proto.Clone(r).(*pb.RegistroPedido)
}

// Revisa si un ID de operación (evento_id o request_id) ya está en la lista de IDs aplicados.
// Es la base de la idempotencia: si ya está, no se vuelve a aplicar.
func contiene(slice []string, id string) bool {
	if id == "" {
		return false
	}
	for _, s := range slice {
		if s == id {
			return true
		}
	}
	return false
}

// Junta dos listas de IDs aplicados eliminando duplicados y dejándolas ordenadas.
// Se usa al mezclar versiones entre réplicas para no perder el historial de operaciones ya ejecutadas.
func unirIDs(a, b []string) []string {
	m := make(map[string]struct{}, len(a)+len(b))
	for _, s := range append(append([]string{}, a...), b...) {
		if s != "" {
			m[s] = struct{}{}
		}
	}
	res := make([]string, 0, len(m))
	for s := range m {
		res = append(res, s)
	}
	sort.Strings(res)
	return res
}

// Asigna un número a cada estado del pedido para saber cuál está más avanzado en el ciclo de vida:
// Recibido (1) < Preparando (2) < En Camino (3) < Entregado (4).
func rangoEstado(e string) int {
	switch strings.ToLower(strings.TrimSpace(e)) {
	case "recibido":
		return 1
	case "preparando":
		return 2
	case "en camino":
		return 3
	case "entregado":
		return 4
	default:
		return 0
	}
}

// Decide qué versión gana en los datos del pipeline (Estado y metadatos de procesamiento).
// Gana el estado más avanzado; si empatan, gana el timestamp de procesamiento más reciente y luego la procesadora.
func ganaEstado(a, b *pb.RegistroPedido) bool {
	if ra, rb := rangoEstado(a.Estado), rangoEstado(b.Estado); ra != rb {
		return ra > rb
	}
	if a.TimestampProcesamiento != b.TimestampProcesamiento {
		return a.TimestampProcesamiento > b.TimestampProcesamiento
	}
	return a.Procesadora >= b.Procesadora
}

// Política determinista de resolución de conflictos cuando dos versiones son concurrentes.
// Resuelve campo por campo para que las 3 réplicas lleguen al mismo resultado sin importar el orden de llegada:
// - Estado: el más avanzado del ciclo de vida.
// - Instruccion_Entrega y Propina: la escritura más reciente por timestamp (desempata por mayor ID de réplica).
// - Reloj: máximo componente a componente de ambos relojes.
func resolverConflicto(local, remoto *pb.RegistroPedido) *pb.RegistroPedido {
	win, lose := remoto, local
	if ganaEstado(local, remoto) {
		win, lose = local, remoto
	}
	res := clonar(win)
	res.Reloj = mergeReloj(local.Reloj, remoto.Reloj)
	res.IdsAplicados = unirIDs(local.IdsAplicados, remoto.IdsAplicados)
	if res.Cadena == "" {
		res.Cadena = lose.Cadena
	}
	if res.TimestampEmision == "" {
		res.TimestampEmision = lose.TimestampEmision
	}

	if remoto.TsInstruccion > local.TsInstruccion ||
		(remoto.TsInstruccion == local.TsInstruccion && remoto.ReplicaInstruccion > local.ReplicaInstruccion) {
		res.InstruccionEntrega, res.TsInstruccion, res.ReplicaInstruccion = remoto.InstruccionEntrega, remoto.TsInstruccion, remoto.ReplicaInstruccion
	} else {
		res.InstruccionEntrega, res.TsInstruccion, res.ReplicaInstruccion = local.InstruccionEntrega, local.TsInstruccion, local.ReplicaInstruccion
	}

	if remoto.TsPropina > local.TsPropina ||
		(remoto.TsPropina == local.TsPropina && remoto.ReplicaPropina > local.ReplicaPropina) {
		res.Propina, res.TsPropina, res.ReplicaPropina = remoto.Propina, remoto.TsPropina, remoto.ReplicaPropina
	} else {
		res.Propina, res.TsPropina, res.ReplicaPropina = local.Propina, local.TsPropina, local.ReplicaPropina
	}
	return res
}

// Carga el archivo JSON guardado en el volumen Docker cuando el Datanode arranca o se reinicia
// después de un docker stop, para no perder escrituras confirmadas.
func (dn *Datanode) cargarEstado() {
	data, err := os.ReadFile(dn.rutaEstado)
	if err != nil {
		log.Printf("[DATANODE-%d] Iniciando almacén vacío (%v)", dn.id, err)
		return
	}
	var cargados map[string]*pb.RegistroPedido
	if err := json.Unmarshal(data, &cargados); err != nil {
		log.Printf("[DATANODE-%d] Error leyendo estado: %v", dn.id, err)
		return
	}
	dn.mu.Lock()
	dn.pedidos = cargados
	dn.mu.Unlock()
	log.Printf("[DATANODE-%d] [RECUPERACION] Cargados %d pedidos desde disco", dn.id, len(cargados))
}

// Guarda el mapa completo de pedidos en el disco (JSON) escribiendo primero en un archivo temporal
// y luego renombrándolo para evitar archivos corruptos si el contenedor se detiene de golpe.
// Debe llamarse siempre con dn.mu bloqueado.
func (dn *Datanode) persistirLocked() error {
	if err := os.MkdirAll(dn.dataDir, 0755); err != nil {
		return err
	}
	data, err := json.Marshal(dn.pedidos)
	if err != nil {
		return err
	}
	tmp := dn.rutaEstado + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, dn.rutaEstado)
}

// Genera el archivo registro_maestro_N.csv ordenado alfabéticamente por ID_Pedido con todas las
// columnas pedidas en el enunciado. Se ejecuta periódicamente y justo antes de apagar el nodo.
func (dn *Datanode) exportarCSV() error {
	dn.csvMu.Lock()
	defer dn.csvMu.Unlock()
	if err := os.MkdirAll(dn.dataDir, 0755); err != nil {
		return err
	}

	dn.mu.RLock()
	ids := make([]string, 0, len(dn.pedidos))
	for id := range dn.pedidos {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	copia := make([]*pb.RegistroPedido, 0, len(ids))
	for _, id := range ids {
		copia = append(copia, clonar(dn.pedidos[id]))
	}
	dn.mu.RUnlock()

	tmp := dn.rutaCSV + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	_ = w.Write([]string{
		"ID_Pedido", "Cadena", "Estado", "Instruccion_Entrega", "Propina",
		"Timestamp_Emision", "Timestamp_Procesamiento", "Origen", "Procesadora", "Reloj_Vectorial",
	})
	for _, r := range copia {
		_ = w.Write([]string{
			r.IdPedido, r.Cadena, r.Estado, r.InstruccionEntrega, strconv.FormatInt(r.Propina, 10),
			r.TimestampEmision, r.TimestampProcesamiento, r.Origen, r.Procesadora, fmtReloj(r.Reloj),
		})
	}
	w.Flush()
	err = w.Error()
	f.Close()
	if err != nil {
		return err
	}
	return os.Rename(tmp, dn.rutaCSV)
}

// Recibe un pedido proveniente de otra réplica (vía gossip o anti-entropía) y lo compara con la copia local:
// - Si no existe aquí, lo guarda.
// - Si el remoto es más nuevo, reemplaza el local.
// - Si son concurrentes, llama a resolverConflicto y guarda la versión combinada.
// Debe llamarse con dn.mu bloqueado.
func (dn *Datanode) aplicarRemotoLocked(rem *pb.RegistroPedido, origen string) (actualizado, conflicto bool) {
	if rem == nil || rem.IdPedido == "" {
		return false, false
	}
	local, existe := dn.pedidos[rem.IdPedido]
	if !existe {
		dn.pedidos[rem.IdPedido] = clonar(rem)
		log.Printf("[DATANODE-%d] [ESCRITURA REMOTA] (%s) Nuevo pedido=%s Estado=%s Reloj=%s",
			dn.id, origen, rem.IdPedido, rem.Estado, fmtReloj(rem.Reloj))
		return true, false
	}

	switch cmpReloj(local.Reloj, rem.Reloj) {
	case 0:
		unidos := unirIDs(local.IdsAplicados, rem.IdsAplicados)
		if len(unidos) > len(local.IdsAplicados) {
			local.IdsAplicados = unidos
			return true, false
		}
	case -1:
		nuevo := clonar(rem)
		nuevo.IdsAplicados = unirIDs(local.IdsAplicados, rem.IdsAplicados)
		dn.pedidos[rem.IdPedido] = nuevo
		log.Printf("[DATANODE-%d] [ESCRITURA REMOTA] (%s) Pedido=%s %s -> %s",
			dn.id, origen, rem.IdPedido, fmtReloj(local.Reloj), fmtReloj(nuevo.Reloj))
		return true, false
	case 2:
		res := resolverConflicto(local, rem)
		dn.pedidos[rem.IdPedido] = res
		log.Printf("[DATANODE-%d] [CONFLICTO] (%s) Pedido=%s local=%s vs remoto=%s -> %s (Estado=%s, Instr='%s', Propina=%d)",
			dn.id, origen, rem.IdPedido, fmtReloj(local.Reloj), fmtReloj(rem.Reloj),
			fmtReloj(res.Reloj), res.Estado, res.InstruccionEntrega, res.Propina)
		return true, true
	}
	return false, false
}

// RPC llamado por las Procesadoras para guardar un sub-lote ya procesado.
// Ignora eventos repetidos (idempotencia por EventoId), incrementa el reloj local
// y persiste en disco antes de responder éxito.
func (dn *Datanode) GuardarLoteProcesado(ctx context.Context, req *pb.GuardarReq) (*pb.GuardarRes, error) {
	dn.mu.Lock()
	defer dn.mu.Unlock()

	aplicados := 0
	for _, p := range req.PedidosProcesados {
		if p.IdPedido == "" {
			continue
		}
		reg, existe := dn.pedidos[p.IdPedido]
		if existe && contiene(reg.IdsAplicados, p.EventoId) {
			continue
		}
		if !existe {
			reg = &pb.RegistroPedido{
				IdPedido: p.IdPedido, Cadena: p.Cadena, Estado: p.Estado,
				TimestampEmision: p.TimestampEmision, TimestampProcesamiento: p.TimestampProcesamiento,
				Origen: p.Origen, Procesadora: p.Procesadora, Reloj: incReloj(nil, dn.id),
			}
			dn.pedidos[p.IdPedido] = reg
		} else {
			cand := &pb.RegistroPedido{Estado: p.Estado, TimestampProcesamiento: p.TimestampProcesamiento, Procesadora: p.Procesadora}
			if ganaEstado(cand, reg) {
				reg.Estado, reg.TimestampProcesamiento, reg.Procesadora = p.Estado, p.TimestampProcesamiento, p.Procesadora
			}
			reg.Reloj = incReloj(reg.Reloj, dn.id)
		}
		reg.IdsAplicados = unirIDs(reg.IdsAplicados, []string{p.EventoId})
		aplicados++
		log.Printf("[DATANODE-%d] [ESCRITURA LOCAL] Sublote=%s Pedido=%s Estado=%s Reloj=%s",
			dn.id, req.SubloteId, p.IdPedido, reg.Estado, fmtReloj(reg.Reloj))
	}

	if aplicados > 0 {
		if err := dn.persistirLocked(); err != nil {
			return &pb.GuardarRes{Exito: false}, err
		}
	}
	return &pb.GuardarRes{Exito: true}, nil
}

// RPC llamado por el Coordinador cuando un Comensal modifica Instruccion_Entrega o Propina.
// Verifica idempotencia usando RequestId, actualiza los campos con su timestamp,
// incrementa el reloj local, persiste en disco y devuelve el nuevo reloj vectorial.
func (dn *Datanode) EscribirComensal(ctx context.Context, req *pb.EscrituraComensalReq) (*pb.EscrituraComensalRes, error) {
	dn.mu.Lock()
	defer dn.mu.Unlock()

	reg, existe := dn.pedidos[req.IdPedido]
	if !existe {
		return &pb.EscrituraComensalRes{Exito: false, Encontrado: false, Mensaje: "pedido no encontrado"}, nil
	}
	if contiene(reg.IdsAplicados, req.RequestId) {
		log.Printf("[DATANODE-%d] [IDEMPOTENCIA] ReqID=%s ya aplicado en Pedido=%s", dn.id, req.RequestId, req.IdPedido)
		return &pb.EscrituraComensalRes{Exito: true, Encontrado: true, Reloj: relojSeguro(reg.Reloj), Pedido: clonar(reg)}, nil
	}

	ahora := time.Now().UnixNano()
	if req.ActualizarInstruccion {
		reg.InstruccionEntrega, reg.TsInstruccion, reg.ReplicaInstruccion = req.InstruccionEntrega, ahora, dn.id
	}
	if req.ActualizarPropina {
		reg.Propina, reg.TsPropina, reg.ReplicaPropina = req.Propina, ahora, dn.id
	}
	reg.Reloj = incReloj(reg.Reloj, dn.id)
	reg.IdsAplicados = unirIDs(reg.IdsAplicados, []string{req.RequestId})

	if err := dn.persistirLocked(); err != nil {
		return &pb.EscrituraComensalRes{Exito: false, Encontrado: true, Mensaje: "error en disco"}, err
	}
	log.Printf("[DATANODE-%d] [ESCRITURA LOCAL] Comensal=%s Pedido=%s Instr='%s' Propina=%d Reloj=%s",
		dn.id, req.ClienteId, req.IdPedido, reg.InstruccionEntrega, reg.Propina, fmtReloj(reg.Reloj))

	return &pb.EscrituraComensalRes{Exito: true, Encontrado: true, Reloj: relojSeguro(reg.Reloj), Pedido: clonar(reg)}, nil
}

// RPC llamado por el Coordinador para leer un pedido con garantía de versión mínima (RYW y MR).
// Si el nodo aún está en anti-entropía o su copia es más vieja que version_minima, intenta
// sincronizarse brevemente con sus pares por gossip; si no logra alcanzarla, responde VersionInsuficiente
// para que el Coordinador pruebe en otra réplica.
func (dn *Datanode) LeerPedido(ctx context.Context, req *pb.LeerPedidoReq) (*pb.LeerPedidoRes, error) {
	dn.mu.RLock()
	listo := dn.listo
	dn.mu.RUnlock()
	if !listo {
		return &pb.LeerPedidoRes{VersionInsuficiente: true, Mensaje: "en anti-entropía"}, nil
	}

	minVer := relojSeguro(req.VersionMinima)
	exigeVer := minVer.D1 > 0 || minVer.D2 > 0 || minVer.D3 > 0

	consultar := func() (*pb.RegistroPedido, bool, bool) {
		dn.mu.RLock()
		defer dn.mu.RUnlock()
		reg, ok := dn.pedidos[req.IdPedido]
		if !ok {
			return nil, false, false
		}
		return clonar(reg), true, !exigeVer || mayorOIgual(reg.Reloj, minVer)
	}

	if reg, ok, cumple := consultar(); ok && cumple {
		return &pb.LeerPedidoRes{Encontrado: true, Pedido: reg}, nil
	}
	if !exigeVer {
		return &pb.LeerPedidoRes{Encontrado: false, Mensaje: "pedido no encontrado"}, nil
	}

	deadline := time.Now().Add(dn.syncWait)
	for time.Now().Before(deadline) {
		for nombre, dir := range dn.descubrirPares() {
			dn.gossipConPar(nombre, dir, false)
			if reg, ok, cumple := consultar(); ok && cumple {
				return &pb.LeerPedidoRes{Encontrado: true, Pedido: reg}, nil
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	_, ok, _ := consultar()
	return &pb.LeerPedidoRes{Encontrado: ok, VersionInsuficiente: true, Mensaje: "versión insuficiente"}, nil
}

// RPC llamado por el Coordinador para obtener una lista de ID_Pedido que existen en este Datanode.
// Permite que Comensales y Paneles elijan pedidos reales sin hardcodear IDs.
func (dn *Datanode) ListarPedidos(ctx context.Context, req *pb.ListarPedidosReq) (*pb.ListarPedidosRes, error) {
	dn.mu.RLock()
	ids := make([]string, 0, len(dn.pedidos))
	for id := range dn.pedidos {
		ids = append(ids, id)
	}
	dn.mu.RUnlock()
	sort.Strings(ids)
	if lim := int(req.Limite); lim > 0 && len(ids) > lim {
		ids = ids[:lim]
	}
	return &pb.ListarPedidosRes{IdsPedidos: ids}, nil
}

// RPC llamado por otro Datanode durante el gossip o la anti-entropía.
// Aplica todos los pedidos que le manda el par, persiste si hubo cambios y devuelve
// su propio estado completo para que el intercambio sea bidireccional (push-pull).
func (dn *Datanode) IntercambiarGossip(ctx context.Context, req *pb.GossipReq) (*pb.GossipRes, error) {
	dn.mu.Lock()
	act, conf := 0, 0
	origen := fmt.Sprintf("Gossip-DN%d", req.IdOrigen)
	for _, rem := range req.Registros {
		a, c := dn.aplicarRemotoLocked(rem, origen)
		if a {
			act++
		}
		if c {
			conf++
		}
	}
	if act > 0 {
		_ = dn.persistirLocked()
	}
	resp := make([]*pb.RegistroPedido, 0, len(dn.pedidos))
	for _, reg := range dn.pedidos {
		resp = append(resp, clonar(reg))
	}
	dn.mu.Unlock()

	if act > 0 || conf > 0 || req.EsAntiEntropia {
		log.Printf("[DATANODE-%d] [GOSSIP] Recibido de DN%d (act=%d, conflictos=%d)", dn.id, req.IdOrigen, act, conf)
	}
	return &pb.GossipRes{IdDestino: dn.id, Registros: resp}, nil
}

// Consulta al Servidor de Nombres con el prefijo "distrieats.almacenamiento." para obtener
// las direcciones IP:puerto de los otros Datanodes que están vivos en ese momento (excluyéndose a sí mismo).
func (dn *Datanode) descubrirPares() map[string]string {
	pares := make(map[string]string)
	conn, err := grpc.NewClient(dn.nsAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return pares
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), dn.grpcTimeout)
	res, err := pb.NewNameServerClient(conn).Listar(ctx, &pb.ListarReq{Prefijo: prefijoDN})
	cancel()
	if err != nil || res == nil {
		return pares
	}
	for n, d := range res.NombresDirecciones {
		if n != dn.nombre && d != "" {
			pares[n] = d
		}
	}
	return pares
}

// Inicia una ronda de gossip con un par específico: le envía todos sus pedidos locales,
// recibe los pedidos del par, mezcla las diferencias y guarda en disco si hubo actualizaciones.
func (dn *Datanode) gossipConPar(nombre, dir string, antiEntropia bool) {
	dn.mu.RLock()
	snap := make([]*pb.RegistroPedido, 0, len(dn.pedidos))
	for _, r := range dn.pedidos {
		snap = append(snap, clonar(r))
	}
	dn.mu.RUnlock()

	conn, err := grpc.NewClient(dir, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), dn.grpcTimeout)
	res, err := pb.NewAlmacenamientoClient(conn).IntercambiarGossip(ctx, &pb.GossipReq{
		IdOrigen: dn.id, EsAntiEntropia: antiEntropia, Registros: snap,
	})
	cancel()
	if err != nil || res == nil {
		log.Printf("[DATANODE-%d] [FALLO PAR] Sin respuesta de %s (%s): %v", dn.id, nombre, dir, err)
		return
	}

	dn.mu.Lock()
	act, conf := 0, 0
	for _, rem := range res.Registros {
		a, c := dn.aplicarRemotoLocked(rem, "Gossip<-"+nombre)
		if a {
			act++
		}
		if c {
			conf++
		}
	}
	if act > 0 {
		_ = dn.persistirLocked()
	}
	dn.mu.Unlock()

	if act > 0 || conf > 0 || antiEntropia {
		log.Printf("[DATANODE-%d] [GOSSIP] Con %s listo (act=%d, conflictos=%d)", dn.id, nombre, act, conf)
	}
}

// Registra este Datanode en el Servidor de Nombres (reintentando si el NameServer aún no parte)
// y deja corriendo en segundo plano una goroutine que renueva su lease periódicamente.
func (dn *Datanode) registrarYRenovar() {
	var client pb.NameServerClient
	for {
		conn, err := grpc.NewClient(dn.nsAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			client = pb.NewNameServerClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), dn.grpcTimeout)
			res, errRPC := client.Registrar(ctx, &pb.RegistroReq{Nombre: dn.nombre, Direccion: dn.pubDir})
			cancel()
			if errRPC == nil && res != nil && res.Exito {
				log.Printf("[DATANODE-%d] Registrado en NameServer: %s -> %s", dn.id, dn.nombre, dn.pubDir)
				break
			}
			conn.Close()
		}
		log.Printf("[DATANODE-%d] Esperando NameServer (%s)... reintentando en 3s", dn.id, dn.nsAddr)
		time.Sleep(3 * time.Second)
	}

	go func() {
		for range time.Tick(time.Duration(getEnvInt("LEASE_INTERVAL_SEG", 3)) * time.Second) {
			ctx, cancel := context.WithTimeout(context.Background(), dn.grpcTimeout)
			res, err := client.RenovarLease(ctx, &pb.HeartbeatReq{Nombre: dn.nombre})
			cancel()
			if err != nil || res == nil || !res.Renovado {
				ctx2, cancel2 := context.WithTimeout(context.Background(), dn.grpcTimeout)
				_, _ = client.Registrar(ctx2, &pb.RegistroReq{Nombre: dn.nombre, Direccion: dn.pubDir})
				cancel2()
			}
		}
	}()
}

// Punto de entrada del Datanode. Sigue este orden exacto:
// 1) Lee configuración por variables de entorno y carga el estado previo desde disco.
// 2) Levanta el servidor gRPC y se registra en el NameServer.
// 3) Ejecuta anti-entropía con todos los pares activos antes de habilitar lecturas (dn.listo = true).
// 4) Lanza en paralelo el gossip periódico y la exportación periódica del CSV.
// 5) Queda esperando una señal de término (Ctrl+C o docker stop) para guardar el estado y el CSV final.
func main() {
	id := int32(getEnvInt("DATANODE_ID", 1))
	puerto := getEnv("GRPC_PORT", fmt.Sprintf("%d", 50070+id))
	dataDir := getEnv("DATA_DIR", "/data")

	dn := &Datanode{
		id:          id,
		nombre:      fmt.Sprintf("%sdatanode%d", prefijoDN, id),
		pubDir:      getEnv("PUBLIC_ADDR", "localhost:"+puerto),
		nsAddr:      getEnv("NAMESERVER_ADDR", "localhost:50050"),
		dataDir:     dataDir,
		rutaEstado:  fmt.Sprintf("%s/estado_datanode_%d.json", dataDir, id),
		rutaCSV:     fmt.Sprintf("%s/registro_maestro_%d.csv", dataDir, id),
		gossipInt:   time.Duration(getEnvInt("GOSSIP_INTERVAL_MS", 2000)) * time.Millisecond,
		csvInt:      time.Duration(getEnvInt("CSV_INTERVAL_SEG", 5)) * time.Second,
		grpcTimeout: time.Duration(getEnvInt("GRPC_TIMEOUT_MS", 3000)) * time.Millisecond,
		syncWait:    time.Duration(getEnvInt("SYNC_WAIT_MS", 1500)) * time.Millisecond,
		pedidos:     make(map[string]*pb.RegistroPedido),
	}

	dn.cargarEstado()

	lis, err := net.Listen("tcp", ":"+puerto)
	if err != nil {
		log.Fatalf("[DATANODE-%d] Error en puerto %s: %v", dn.id, puerto, err)
	}
	srv := grpc.NewServer()
	pb.RegisterAlmacenamientoServer(srv, dn)
	go func() {
		log.Printf("[DATANODE-%d] Escuchando gRPC en :%s", dn.id, puerto)
		_ = srv.Serve(lis)
	}()

	dn.registrarYRenovar()

	// Anti-entropía inicial antes de habilitar lecturas
	pares := dn.descubrirPares()
	log.Printf("[DATANODE-%d] [RECUPERACION] Anti-entropía con %d par(es)...", dn.id, len(pares))
	for n, d := range pares {
		dn.gossipConPar(n, d, true)
	}
	_ = dn.exportarCSV()
	dn.mu.Lock()
	dn.listo = true
	dn.mu.Unlock()
	log.Printf("[DATANODE-%d] Listo para atender lecturas y escrituras", dn.id)

	// Gossip periódico y exportación CSV periódica
	go func() {
		for range time.Tick(dn.gossipInt) {
			p := dn.descubrirPares()
			if len(p) == 0 {
				continue
			}
			nombres := make([]string, 0, len(p))
			for n := range p {
				nombres = append(nombres, n)
			}
			elegido := nombres[rand.Intn(len(nombres))]
			dn.gossipConPar(elegido, p[elegido], false)
		}
	}()
	go func() {
		for range time.Tick(dn.csvInt) {
			_ = dn.exportarCSV()
		}
	}()

	// Cierre limpio con volcado final de CSV
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh)
	for sig := range sigCh {
		if sig == os.Interrupt || sig.String() == "terminated" || sig.String() == "interrupt" {
			log.Printf("[DATANODE-%d] Señal %v recibida. Exportando CSV final...", dn.id, sig)
			break
		}
	}
	dn.mu.Lock()
	_ = dn.persistirLocked()
	dn.mu.Unlock()
	_ = dn.exportarCSV()
	srv.GracefulStop()
}
