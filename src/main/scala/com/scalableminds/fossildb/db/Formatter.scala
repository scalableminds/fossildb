package com.scalableminds.fossildb.db

import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit
import scala.collection.mutable.ListBuffer

object Formatter {

  /**
   * A chunk's key range, from begin to end (None: open). A chunk begins right after the end of the previous one
   * (end + 0x00), so this shows that end, exclusive.
   */
  def formatKeyRange(begin: Option[Array[Byte]], end: Option[Array[Byte]]): String = {
    def formatKey(key: Array[Byte]): String = {
      val text = new String(key, StandardCharsets.UTF_8)
      if (text.length > 60) text.take(60) + "…" else text
    }
    val from = begin.map(key => s"(${formatKey(key.dropRight(1))}").getOrElse("[start")
    s"$from … ${end.map(formatKey).getOrElse("end")}]"
  }

  def formatBytes(numBytes: Long): String = {
    val units = List("B", "KB", "MB", "GB", "TB", "PB")
    val exponent =
      if (numBytes < 1000) 0 else math.min((math.log10(numBytes.toDouble) / 3).toInt, units.length - 1)
    val value = numBytes / math.pow(1000, exponent)
    if (exponent == 0) s"$numBytes B" else f"$value%.1f ${units(exponent)}"
  }

  def pluralize(string: String, amount: Int): String =
    if (amount == 1) string else s"${string}s"

  def formatDuration(nanos: Long): String = {
    val minuteRoundingThresholdMillisForRenderingMillis = 59995
    val minuteRoundingThresholdMillisForRenderingSeconds = 59499
    // Truncated towards zero, like FiniteDuration.toMillis
    val millis = TimeUnit.NANOSECONDS.toMillis(nanos)
    val sign = if (millis < 0) "-" else ""
    var millisAbs = Math.abs(millis)

    if (millisAbs < 1000) {
      s"$sign${millisAbs}ms"
    } else if (millisAbs < minuteRoundingThresholdMillisForRenderingMillis) { // up to 2 decimals for < 60s
      // Round once, so that e.g. 1995ms carries over into the seconds: 2s
      val totalCentis = Math.round(millisAbs.toDouble / 10)
      val wholeSeconds = totalCentis / 100
      val centis = totalCentis % 100
      if (centis == 0) f"$sign${wholeSeconds}s"
      else if (centis % 10 == 0) f"$sign$wholeSeconds.${centis / 10}s"
      else f"$sign$wholeSeconds.$centis%02ds"
    } else {
      val labelElements: ListBuffer[String] = new ListBuffer[String]

      var days = Math.floor(millisAbs.toDouble / 1000 / 3600 / 24).toLong
      if (
        millisAbs - days * 24 * 3600 * 1000 > 23 * 3600 * 1000 + 59 * 60 * 1000 + minuteRoundingThresholdMillisForRenderingSeconds
      ) { // extra day to avoid 24h/60m/60s
        days += 1
      }
      val includeSeconds = days == 0
      if (days > 0) {
        labelElements.addOne(pluralize(s"$days day", days.toInt))
        millisAbs -= days * 24 * 3600 * 1000
      }

      var hours = Math.floor(millisAbs.toDouble / 3600 / 1000).toLong
      if (millisAbs - hours * 3600 * 1000 > 59 * 60 * 1000 + minuteRoundingThresholdMillisForRenderingSeconds) { // extra hour to avoid 60m/60s
        hours += 1
      }
      if (hours > 0) {
        labelElements.addOne(s"${hours}h")
        millisAbs -= hours * 3600 * 1000
      }

      var minutes = Math.floor(millisAbs.toDouble / 60 / 1000).toLong
      if (millisAbs - minutes * 60 * 1000 > minuteRoundingThresholdMillisForRenderingSeconds) { // extra minute to avoid 60s
        minutes += 1
      }
      if (minutes > 0) {
        millisAbs -= minutes * 60 * 1000
        labelElements.addOne(s"${minutes}m")
      }

      val seconds = Math.round(millisAbs.toDouble / 1000)
      if (includeSeconds && seconds > 0) {
        labelElements += s"${seconds}s"
      }

      sign + labelElements.mkString(" ")
    }
  }
}
