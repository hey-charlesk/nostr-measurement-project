package cs440.nostrmeasure

import okhttp3.Dispatcher
import okhttp3.OkHttpClient
import java.util.concurrent.TimeUnit

object Http {
    private val base: OkHttpClient by lazy {
        val dispatcher = Dispatcher().apply {
            maxRequests = 1024
            maxRequestsPerHost = 64
        }
        OkHttpClient.Builder()
            .dispatcher(dispatcher)
            .connectTimeout(10, TimeUnit.SECONDS)
            .readTimeout(15, TimeUnit.SECONDS)
            .writeTimeout(15, TimeUnit.SECONDS)
            .retryOnConnectionFailure(false)
            .followRedirects(true)
            .addInterceptor { chain ->
                chain.proceed(chain.request().newBuilder().header("User-Agent", Config.userAgent).build())
            }
            .build()
    }

    // Plain HTTP (NIP-11, ip-api).
    val http: OkHttpClient get() = base

    // WebSocket client: no read timeout, our own deadlines govern every subscription.
    val ws: OkHttpClient by lazy { base.newBuilder().readTimeout(0, TimeUnit.MILLISECONDS).build() }

    // Long-lived sockets for the monitor. OkHttp keeps every open WebSocket inside a dispatcher
    // slot for its whole life, so the limit must exceed the relay count. Pings catch dead TCP
    // paths that would otherwise look like a silent relay.
    val wsLive: OkHttpClient by lazy {
        base.newBuilder()
            .dispatcher(Dispatcher().apply { maxRequests = 8192; maxRequestsPerHost = 256 })
            .readTimeout(0, TimeUnit.MILLISECONDS)
            .pingInterval(60, TimeUnit.SECONDS)
            .build()
    }

    // Same, without pings: for relays whose proxies never answer them (OkHttp would otherwise
    // close the socket after one missed pong). Dead sockets there are caught by the idle watchdog.
    val wsLiveNoPing: OkHttpClient by lazy {
        base.newBuilder()
            .dispatcher(Dispatcher().apply { maxRequests = 8192; maxRequestsPerHost = 256 })
            .readTimeout(0, TimeUnit.MILLISECONDS)
            .build()
    }

    fun shutdown() {
        base.dispatcher.executorService.shutdown()
        base.connectionPool.evictAll()
    }
}
