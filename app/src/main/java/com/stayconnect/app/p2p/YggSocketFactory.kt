package com.stayconnect.app.p2p

import com.stayconnect.app.AppLog

import java.io.IOException
import java.net.ConnectException
import java.net.Inet6Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Socket
import java.net.SocketAddress
import java.net.SocketException
import java.net.SocketTimeoutException
import java.nio.channels.SocketChannel
import javax.net.SocketFactory

internal class YggSocketFactory(
    private val apiAddress: InetSocketAddress = InetSocketAddress("127.0.0.1", YggNode.CONNECT_API_PORT),
) : SocketFactory() {
    override fun createSocket(): Socket = YggSocket(apiAddress)

    override fun createSocket(host: String, port: Int): Socket = createSocket().apply {
        connect(InetSocketAddress(host, port))
    }

    override fun createSocket(host: String, port: Int, localHost: InetAddress, localPort: Int): Socket =
        createSocket().apply {
            bind(InetSocketAddress(localHost, localPort))
            connect(InetSocketAddress(host, port))
        }

    override fun createSocket(host: InetAddress, port: Int): Socket = createSocket().apply {
        connect(InetSocketAddress(host, port))
    }

    override fun createSocket(address: InetAddress, port: Int, localAddress: InetAddress, localPort: Int): Socket =
        createSocket().apply {
            bind(InetSocketAddress(localAddress, localPort))
            connect(InetSocketAddress(address, port))
        }
}

private class YggSocket(private val apiAddress: InetSocketAddress) : Socket() {
    private val tunnel = Socket()
    private var destination: InetSocketAddress? = null
    private var configuredSoTimeout = 0

    override fun connect(endpoint: SocketAddress?, timeout: Int) {
        val target = endpoint as? InetSocketAddress
            ?: throw SocketException("Ygg connection requires an IPv6 socket address")
        if (target.port !in 1..65535) throw SocketException("Ygg destination port is invalid")
        val address = try {
            InetAddress.getByName(target.hostString)
        } catch (e: IOException) {
            throw SocketException("Invalid Ygg destination: ${e.message}")
        }
        val bytes = address.address
        if (address !is Inet6Address || bytes[0].toInt() and 0xfe != 0x02) {
            throw SocketException("Ygg connections require a Yggdrasil IPv6 address")
        }

        destination = InetSocketAddress(address, target.port)
        try {
            tunnel.connect(apiAddress, timeout)
            tunnel.tcpNoDelay = true
            tunnel.soTimeout = timeout.takeIf { it > 0 } ?: 10_000
            val output = tunnel.getOutputStream()
            output.write(byteArrayOf(0x59, 0x47, 0x43, 0x31) + bytes + byteArrayOf(
                (target.port shr 8).toByte(),
                target.port.toByte(),
            ))
            output.flush()
            when (val response = tunnel.getInputStream().read()) {
                0 -> {
                    tunnel.soTimeout = configuredSoTimeout
                    AppLog.d("ygg-tcp", "outbound TCP tunnel ready to [${target.hostString}]:${target.port}")
                }
                -1 -> throw ConnectException("Ygg connect API closed before responding")
                else -> throw ConnectException(
                    "Ygg node rejected [${target.hostString}]:${target.port} (connect API response $response)",
                )
            }
        } catch (e: IOException) {
            runCatching { tunnel.close() }
            AppLog.w(
                "ygg-tcp",
                "outbound TCP tunnel to [${target.hostString}]:${target.port} failed: ${e.javaClass.simpleName}: ${e.message}",
            )
            if (e is SocketTimeoutException) {
                throw ConnectException("Timed out connecting to Ygg destination [${target.hostString}]:${target.port}")
            }
            throw e
        }
    }

    override fun bind(bindpoint: SocketAddress?) = tunnel.bind(bindpoint)
    override fun getInputStream() = tunnel.getInputStream()
    override fun getOutputStream() = tunnel.getOutputStream()
    override fun close() = tunnel.close()
    override fun shutdownInput() = tunnel.shutdownInput()
    override fun shutdownOutput() = tunnel.shutdownOutput()
    override fun isConnected() = tunnel.isConnected
    override fun isBound() = tunnel.isBound
    override fun isClosed() = tunnel.isClosed
    override fun isInputShutdown() = tunnel.isInputShutdown
    override fun isOutputShutdown() = tunnel.isOutputShutdown
    override fun getInetAddress(): InetAddress? = destination?.address
    override fun getPort() = destination?.port ?: 0
    override fun getRemoteSocketAddress(): SocketAddress? = destination
    override fun getLocalAddress(): InetAddress? = tunnel.localAddress
    override fun getLocalPort() = tunnel.localPort
    override fun getLocalSocketAddress(): SocketAddress? = tunnel.localSocketAddress
    override fun getChannel(): SocketChannel? = null
    override fun setSoTimeout(timeout: Int) {
        configuredSoTimeout = timeout
        tunnel.setSoTimeout(timeout)
    }

    override fun getSoTimeout() = configuredSoTimeout
    override fun setTcpNoDelay(on: Boolean) = tunnel.setTcpNoDelay(on)
    override fun getTcpNoDelay() = tunnel.tcpNoDelay
    override fun setKeepAlive(on: Boolean) = tunnel.setKeepAlive(on)
    override fun getKeepAlive() = tunnel.keepAlive
    override fun setReuseAddress(on: Boolean) = tunnel.setReuseAddress(on)
    override fun getReuseAddress() = tunnel.reuseAddress
    override fun setSendBufferSize(size: Int) = tunnel.setSendBufferSize(size)
    override fun getSendBufferSize() = tunnel.sendBufferSize
    override fun setReceiveBufferSize(size: Int) = tunnel.setReceiveBufferSize(size)
    override fun getReceiveBufferSize() = tunnel.receiveBufferSize
    override fun setSoLinger(on: Boolean, linger: Int) = tunnel.setSoLinger(on, linger)
    override fun getSoLinger() = tunnel.soLinger
    override fun setTrafficClass(tc: Int) = tunnel.setTrafficClass(tc)
    override fun getTrafficClass() = tunnel.trafficClass
    override fun sendUrgentData(data: Int) = tunnel.sendUrgentData(data)
}
