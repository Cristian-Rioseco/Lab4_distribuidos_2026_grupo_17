Lab 4: Sistemas Distribuidos - DistriEats

Repositorio GitHub: https://github.com/Cristian-Rioseco/Lab4_distribuidos_2026_grupo_17


Cristian Rioseco (202204507-8) - rol de creacion: proto, nameserver, datanodes replicados, coordinador, comensales, dockercompose y makefile.
Jaime Donoso (202273645-3) - rol de creacion: Extractor, cliente y broker (propagacion de evento_id), paneles.
Dan Gonzales (202273543-0) - rol de creacion: Procesadores, comensales, docker compose y pruebas en MVs.

Distribución en Máquinas Virtuales:
VM1 (dist065): Base de Datos Legada (PostgreSQL), Cliente Emisor, Extractor Histórico.
VM2 (dist066): RabbitMQ, Broker de Logística, Procesadora 1 (Trabajadora/Líder), Datanode Central 1, Coordinador (Gateway de Consultas).
VM3 (dist067): Servidor de Nombres, Procesadora 2 (Trabajadora/Líder), Datanode Central 2, Paneles de Seguimiento (2).
VM4 (dist068): Procesadora 3 (Trabajadora/Líder), Datanode Central 3, Comensales (3).

Política de Resolución de Conflictos:
Cada pedido almacenado en los Datanodes mantiene un reloj vectorial de 3 componentes [d1, d2, d3] (una por cada réplica). Al intercambiar versiones mediante gossip o anti-entropía:
- Si un reloj es mayor o igual componente a componente que el otro, existe relación causal y se conserva la versión más reciente.
- Si son concurrentes (conflicto), se fusionan los relojes tomando el máximo de cada componente y se resuelve campo a campo de forma determinista para que las 3 réplicas converjan al mismo estado sin importar el orden de llegada:
  * Estado: gana el estado más avanzado del ciclo de vida del pedido (Recibido < Preparando < En Camino < Entregado).
  * Instruccion_Entrega y Propina: gana la escritura con el timestamp más reciente, desempatando por el ID de la réplica.
- Además, cada evento del pipeline (evento_id) y cada escritura de comensal (request_id) queda registrado para asegurar idempotencia y evitar duplicados ante reintentos.

Instrucciones de Ejecución
Para el correcto funcionamiento del sistema, es recomendable levantar las máquinas en el orden indicado a continuación (de todas formas todas las entidades reintentan sus conexiones iniciales si parten en otro orden). Cada comando debe ejecutarse en la terminal correspondiente a su Máquina Virtual tras acceder por SSH.

Requisito para la mv2

Dado que las máquinas de la U ya tienen el rabbitmq, antes de levantar la VM2 debemos detener dicho servicio para evitar colisiones con el contenedor de Docker (ya esta desde antes en nuestras maquinas para probar el codigo):
sudo systemctl stop rabbitmq-server    (ya no es necesario)


Orden de Encendido (paso a paso, puede llegar y copiar ):

1. Levantar VM3 (aca esta el nameserver, por eso es la primera)
ssh dist@dist067.inf.santiago.usm.cl
cd Grupo17-Lab4
cd Grupo17-Lab4   (dos veces por que se creo una carpeta en el server)
sudo make docker-VM3

3. Levantar VM2 (aca esta rabbitmq, broker, datanode1 y el coordinador)
ssh dist@dist066.inf.santiago.usm.cl
cd Grupo17-Lab4
cd Grupo17-Lab4
sudo make docker-VM2

5. Levantar VM4 (aca esta la procesadora 3, datanode3 y los comensales)
ssh dist@dist068.inf.santiago.usm.cl
cd Grupo17-Lab4
cd Grupo17-Lab4
sudo make docker-VM4

7. Levantar VM1 (aca parte la ingesta desde la bd)
ssh dist@dist065.inf.santiago.usm.cl
cd Grupo17-Lab4
cd Grupo17-Lab4
sudo make docker-VM1

Importante:

Si se abren múltiples terminales para observar los logs en tiempo real (por ejemplo, el registro en el NameServer o las validaciones RYW/MR), es probable que la terminal se congele o deje de mostrar nuevos eventos tras un rato de no usarla. Esto es normal de los servidores de la U, cortan la conexión SSH por timeout. Si eso pasa, simplemente vuelva a conectarse a la máquina y ejecute "sudo docker compose -f docker-compose-mvX.yml logs -f" para volver a ver.

Los archivos de salida quedan guardados en la carpeta ./datos de cada máquina (registro_maestro_1.csv y Reporte.txt en VM2, registro_maestro_2.csv en VM3 y registro_maestro_3.csv en VM4).

Apagado y Limpieza

para apagar y limpiar haga:

sudo make down-VMX

(Reemplazando la X por el número de la máquina correspondiente).

(IMPORTANTE: toma alrededor de 200-300 segundos por cada vm)
(sudo docker compose -f docker-compose-mv3.yml logs -f     : este para ver que esta pasando)
