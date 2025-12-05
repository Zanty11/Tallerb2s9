# Taller Individual  3
## Reactive Stream

**Semana**: 9

**Objetivos**:

- Aplicar los conocimientos sobre Reactive Stream.
- Generar y procesar flujos de datos reactivos.

### Descripción:

Resuelva los siguientes problemas.

### Problema 1
**Sincronización de Sensores**

Descripción: Simula dos sensores que emiten valores periódicos:

- Sensor1: Rango [20°C, 30°C], cada 1 segundo.
- Sensor2: Rango [30°C, 40°C], cada 1.5 segundos.
- Usa zip para combinar los valores de ambos sensores en un solo flujo.
- Detén el flujo después de 10 pares de valores.
- Genera una alerta si la diferencia absoluta entre las lecturas de Sensor1 y Sensor2 es mayor a 5°C.
  

```mathematica
Sensor1: 22°C, Sensor2: 27°C, Difference: 5°C
Sensor1: 24°C, Sensor2: 34°C, Difference: 10°C
🚨 ALERT! Significant difference detected: 10°C
```
CODIGO:
```
import rx.lang.scala.Observable
import scala.concurrent.duration._
import scala.util.Random

object SincronizacionSensores extends App {

  // Generador de valores aleatorios en un rango
  def getSensorValue(min: Double, max: Double): Double = {
    min + Random.nextDouble() * (max - min)
  }

  // Sensor 1: Emite cada 1 segundo (20°C - 30°C)
  val sensor1 = Observable.interval(1.second)
    .map(_ => getSensorValue(20, 30))

  // Sensor 2: Emite cada 1.5 segundos (30°C - 40°C)
  val sensor2 = Observable.interval(1.5.seconds)
    .map(_ => getSensorValue(30, 40))

  println("--- Iniciando Monitoreo de Sensores ---")

  // Combinamos con ZIP: El flujo resultante tendrá la velocidad del MÁS LENTO (1.5s)
  sensor1.zip(sensor2)
    .take(10) // Detener después de 10 pares
    .subscribe(
      onNext = { case (t1, t2) =>
        val diff = Math.abs(t1 - t2)
        val formattedT1 = f"$t1%1.1f°C"
        val formattedT2 = f"$t2%1.1f°C"

        print(f"Sensor1: $formattedT1, Sensor2: $formattedT2, Difference: $diff%1.1f°C")

        if (diff > 5.0) {
          println(f" -> ALERT! Significant difference: $diff%1.1f°C")
        } else {
          println("") // Salto de línea normal
        }
      },
      onError = e => println(s"Error: $e"),
      onCompleted = () => println("--- Monitoreo Finalizado ---")
    )

  // Necesario para mantener el programa vivo en scripts simples de consola
  Thread.sleep(20000)
}
```

### Problema 2
**Sistema de Alerta Complejo**

Descripción: Simula tres sensores que emiten datos periódicos:

- Sensor1: Temperatura (20°C a 30°C).
- Sensor2: Humedad (40% a 60%).
- Sensor3: Presión (950 hPa a 1050 hPa).
- Combina los datos de los tres sensores y detecta si alguna de las métricas está fuera de rango.
- Detén el flujo después de 20 combinaciones.

```yaml
Temperature: 22°C, Humidity: 50%, Pressure: 970 hPa
Temperature: 25°C, Humidity: 42%, Pressure: 1055 hPa
🚨 ALERT! Pressure out of range: 1055 hPa
...
```
Codigo:
```
import rx.lang.scala.Observable
import scala.concurrent.duration._
import scala.util.Random

object SistemaAlertaComplejo extends App {

  // Función auxiliar para generar valores aleatorios
  def getVal(min: Double, max: Double): Double = min + Random.nextDouble() * (max - min)

  // Definimos los rangos seguros para la validación
  val tempRange = (20.0, 30.0)
  val humRange  = (40.0, 60.0)
  val pressRange = (950.0, 1050.0)

  // Simuladores de sensores
  // Sensor1 (Temperatura)
  val sTemp = Observable.interval(1.second).map(_ => getVal(15, 35))
  // Sensor2 (Humedad)
  val sHum  = Observable.interval(1.second).map(_ => getVal(35, 65))
  // Sensor3 (Presión)
  val sPress = Observable.interval(1.second).map(_ => getVal(945, 1055))

  println("--- Iniciando Sistema de Alerta Complejo ---")

  // Combinación de los tres flujos usando zip
  // sTemp zip sHum crea una tupla ((Temp, Hum), Press) al hacer el segundo zip
  sTemp.zip(sHum).zip(sPress)
    .map { case ((t, h), p) => (t, h, p) } // Aplanamos la tupla para que sea más fácil de leer
    .take(20) // Detener después de 20 combinaciones
    .subscribe(
      onNext = { case (t, h, p) =>
        val tStr = f"$t%1.1f°C"
        val hStr = f"$h%1.2f%%"
        val pStr = f"$p%1.2f hPa"

        print(f"Temp: $tStr, Hum: $hStr, Press: $pStr")

        // Lógica de validación
        var alert = false
        if (t < tempRange._1 || t > tempRange._2) { print(f" | Temp Alert ($tStr)"); alert = true }
        if (h < humRange._1 || h > humRange._2) { print(f" | Hum Alert ($hStr)"); alert = true }
        if (p < pressRange._1 || p > pressRange._2) { print(f" | Press Alert ($pStr)"); alert = true }

        println("") // Salto de línea al final de cada lectura
      },
      // --- manejo de error requerido ---
      onError = e => println(s"Ocurrió un error inesperado: ${e.getMessage}"),
      onCompleted = () => println("--- Análisis Completo ---")
    )

  // Mantiene el programa vivo para ver la ejecución asíncrona
  Thread.sleep(25000)
}
```
### Calificación:

Una vez que termine la primera parte (a lápiz y papel), debe presentar su trabajo a su docente para poder continuar con la segunda parte (última pregunta)

- 10 puntos si presenta en el horario de prácticas y experimentación.
- 7 puntos presenta en el horario de tutoría

La hora máxima de presentación será las 08h30
