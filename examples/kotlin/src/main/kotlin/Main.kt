import dev.cairn.Cairn
import kotlin.system.exitProcess

fun main() {
    val cairn = Cairn(System.getenv("CAIRN_URL"), System.getenv("CAIRN_KEY"))
    for (total in listOf(10, 20, 30)) {
        cairn.track("sales.order.placed", mapOf("app_version" to "kotlin", "payload" to mapOf("total" to total)))
    }
    val report = cairn.flush()
    println("kotlin: $report")
    exitProcess(if (report.delivered == 3) 0 else 1)
}
