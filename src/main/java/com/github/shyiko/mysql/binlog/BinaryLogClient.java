/*
 * Copyright 2013 Stanley Shyiko
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.github.shyiko.mysql.binlog;

import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeader;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.GtidTaggedEventData;
import com.github.shyiko.mysql.binlog.event.MariadbGtidEventData;
import com.github.shyiko.mysql.binlog.event.MariadbGtidListEventData;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.ChecksumType;
import com.github.shyiko.mysql.binlog.event.deserialization.EventChecksumMismatchException;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializationException;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer.EventDataWrapper;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer.MySqlReplicationInputStream;
import com.github.shyiko.mysql.binlog.event.deserialization.GtidEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.HeartbeatV2EventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.MariadbGtidEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.MariadbGtidListEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.QueryEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.RotateEventDataDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import com.github.shyiko.mysql.binlog.jmx.BinaryLogClientMXBean;
import com.github.shyiko.mysql.binlog.network.AuthenticationException;
import com.github.shyiko.mysql.binlog.network.Authenticator;
import com.github.shyiko.mysql.binlog.network.ClientCapabilities;
import com.github.shyiko.mysql.binlog.network.DefaultSSLSocketFactory;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import com.github.shyiko.mysql.binlog.network.SSLSocketFactory;
import com.github.shyiko.mysql.binlog.network.ServerException;
import com.github.shyiko.mysql.binlog.network.SocketFactory;
import com.github.shyiko.mysql.binlog.network.TLSHostnameVerifier;
import com.github.shyiko.mysql.binlog.network.protocol.ColumnDefinitionPacket;
import com.github.shyiko.mysql.binlog.network.protocol.ErrorPacket;
import com.github.shyiko.mysql.binlog.network.protocol.GreetingPacket;
import com.github.shyiko.mysql.binlog.network.protocol.Packet;
import com.github.shyiko.mysql.binlog.network.protocol.PacketChannel;
import com.github.shyiko.mysql.binlog.network.protocol.ResultSetRowPacket;
import com.github.shyiko.mysql.binlog.network.protocol.command.BinlogPositionOutOfRangeException;
import com.github.shyiko.mysql.binlog.network.protocol.command.Command;
import com.github.shyiko.mysql.binlog.network.protocol.command.DumpBinaryLogCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.DumpBinaryLogGtidCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.PingCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.QueryCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.SSLRequestCommand;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.security.GeneralSecurityException;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * MySQL replication stream client.
 *
 * @author <a href="mailto:stanley.shyiko@gmail.com">Stanley Shyiko</a>
 */
public class BinaryLogClient implements BinaryLogClientMXBean {

    private static final SSLSocketFactory DEFAULT_REQUIRED_SSL_MODE_SOCKET_FACTORY = new DefaultSSLSocketFactory() {

        @Override
        protected void initSSLContext(SSLContext sc) throws GeneralSecurityException {
            sc.init(null, new TrustManager[]{
                new X509TrustManager() {

                    @Override
                    public void checkClientTrusted(X509Certificate[] x509Certificates, String s)
                        throws CertificateException { }

                    @Override
                    public void checkServerTrusted(X509Certificate[] x509Certificates, String s)
                        throws CertificateException { }

                    @Override
                    public X509Certificate[] getAcceptedIssuers() {
                        return new X509Certificate[0];
                    }
                }
            }, null);
        }
    };
    private static final SSLSocketFactory DEFAULT_VERIFY_CA_SSL_MODE_SOCKET_FACTORY = new DefaultSSLSocketFactory();

    // https://dev.mysql.com/doc/internals/en/sending-more-than-16mbyte.html
    private static final int MAX_PACKET_LENGTH = 16777215;

    private final Logger logger = Logger.getLogger(getClass().getName());

    private final String hostname;
    private final int port;
    private final String schema;
    private final String username;
    private final String password;

    private boolean blocking = true;
    private long serverId = 65535;
    private volatile String binlogFilename;
    private volatile long binlogPosition = 4;
    private volatile long connectionId;
    private SSLMode sslMode = SSLMode.DISABLED;
    private boolean useNonGracefulDisconnect = false;

    protected GtidSet gtidSet;
    protected final Object gtidSetAccessLock = new Object();
    private boolean gtidSetFallbackToPurged;
    private boolean gtidEnabled = false;
    // MariaDB streams from the binlog position while no GTID is known, even if GTID is enabled.
    private volatile boolean streamingFromPosition;
    private boolean useBinlogFilenamePositionInGtidMode;
    protected Object gtid;
    private boolean tx;
    private volatile String transactionStartFilename;
    private volatile long transactionStartPosition;

    private EventDeserializer eventDeserializer = new EventDeserializer();

    private final List<EventListener> eventListeners = new CopyOnWriteArrayList<>();
    private final List<LifecycleListener> lifecycleListeners = new CopyOnWriteArrayList<>();

    private SocketFactory socketFactory;
    private SSLSocketFactory sslSocketFactory;

    protected volatile PacketChannel channel;
    // visible for testing
    volatile boolean connected;
    private volatile long masterServerId = -1;
    private boolean serverFactsEnabled;
    private volatile ServerFacts serverFacts;

    private ThreadFactory threadFactory;

    private boolean keepAlive = true;
    private long keepAliveInterval = TimeUnit.MINUTES.toMillis(1);
    private int keepAliveMaxReconnectAttempts;

    private long heartbeatInterval;
    private volatile long eventLastSeenNanos;
    // visible for testing
    volatile boolean eventSeenSinceConnect;

    private long connectTimeout = TimeUnit.SECONDS.toMillis(3);

    private long netWriteTimeout;

    private long netReadTimeout;

    private volatile ExecutorService keepAliveThreadExecutor;
    private volatile Thread keepAliveThread;

    private final ReentrantLock connectLock = new ReentrantLock();
    // The keepalive executor a reconnect runs for, on the keepalive thread and on the reader it starts.
    private final ThreadLocal<ExecutorService> keepAliveReconnectOwner = new ThreadLocal<>();
    private final Lock keepAliveThreadExecutorLock = new ReentrantLock();
    private boolean useSendAnnotateRowsEvent;

    private BinaryLogDatabaseVersion databaseVersion;
    private int mariaDbSlaveCapability = 4;

    /**
     * Alias for BinaryLogClient("localhost", 3306, &lt;no schema&gt; = null, username, password).
     * @see BinaryLogClient#BinaryLogClient(String, int, String, String, String)
	 * @param username login name
	 * @param password password
     */
    public BinaryLogClient(String username, String password) {
        this("localhost", 3306, null, username, password);
    }

    /**
     * Alias for BinaryLogClient("localhost", 3306, schema, username, password).
     * @see BinaryLogClient#BinaryLogClient(String, int, String, String, String)
	 * @param schema database name, nullable
	 * @param username login name
	 * @param password password
     */
    public BinaryLogClient(String schema, String username, String password) {
        this("localhost", 3306, schema, username, password);
    }

    /**
     * Alias for BinaryLogClient(hostname, port, &lt;no schema&gt; = null, username, password).
     * @see BinaryLogClient#BinaryLogClient(String, int, String, String, String)
	 * @param hostname mysql server hostname
     * @param port mysql server port
	 * @param username login name
	 * @param password password
     */
    public BinaryLogClient(String hostname, int port, String username, String password) {
        this(hostname, port, null, username, password);
    }

    /**
     * @param hostname mysql server hostname
     * @param port mysql server port
     * @param schema database name, nullable. Note that this parameter has nothing to do with event filtering. It's
     * used only during the authentication.
     * @param username login name
     * @param password password
     */
    public BinaryLogClient(String hostname, int port, String schema, String username, String password) {
        this.hostname = hostname;
        this.port = port;
        this.schema = schema;
        this.username = username;
        this.password = password;
    }

    public boolean isBlocking() {
        return blocking;
    }

    /**
     * @param blocking blocking mode. If set to false - BinaryLogClient will disconnect after the last event.
     */
    public void setBlocking(boolean blocking) {
        this.blocking = blocking;
    }

    public SSLMode getSSLMode() {
        return sslMode;
    }

    public void setSSLMode(SSLMode sslMode) {
        if (sslMode == null) {
            throw new IllegalArgumentException("SSL mode cannot be NULL");
        }
        this.sslMode = sslMode;
    }

    public void setUseNonGracefulDisconnect(boolean useNonGracefulDisconnect) {
        this.useNonGracefulDisconnect = useNonGracefulDisconnect;
    }

    public long getMasterServerId() {
        return this.masterServerId;
    }

    /**
     * @return whether the client reads {@link ServerFacts} when it connects (false by default)
     * @see #setServerFactsEnabled(boolean)
     */
    public boolean isServerFactsEnabled() {
        return serverFactsEnabled;
    }

    /**
     * @param serverFactsEnabled true to read {@link ServerFacts}, such as {@code read_only} and the running
     * replication channels, on the binary log connection whenever it connects, before it requests the stream. The
     * statements need at most the {@code REPLICATION CLIENT} privilege, except the one for the role of a Group
     * Replication member, which reads {@code performance_schema}. A statement that the server rejects leaves its
     * facts null, and does not fail the connect.
     * @see #getServerFacts()
     */
    public void setServerFactsEnabled(boolean serverFactsEnabled) {
        this.serverFactsEnabled = serverFactsEnabled;
    }

    /**
     * @return facts about the server that provided the binary log stream when the client last connected, null if
     * {@link #setServerFactsEnabled(boolean)} is off. Like {@link #getMasterServerId()}, they are read on the binary
     * log connection, so they describe the server that provides the stream, as of the time of the connect. They are
     * available to {@link LifecycleListener#onConnect(BinaryLogClient)}, and are kept while the client is
     * disconnected.
     */
    public ServerFacts getServerFacts() {
        return serverFacts;
    }

    /**
     * @return server id (65535 by default)
     * @see #setServerId(long)
     */
    public long getServerId() {
        return serverId;
    }

    /**
     * @param serverId server id (in the range from 1 to 2^32 - 1). This value MUST be unique across whole replication
     * group (that is, different from any other server id being used by any master or slave). Keep in mind that each
     * binary log client (mysql-binlog-connector-java/BinaryLogClient, mysqlbinlog, etc) should be treated as a
     * simplified slave and thus MUST also use a different server id.
     * @see #getServerId()
     */
    public void setServerId(long serverId) {
        this.serverId = serverId;
    }

    /**
     * @return binary log filename, nullable (and null be default). Note that this value is automatically tracked by
     * the client and thus is subject to change (in response to {@link EventType#ROTATE}, for example).
     * @see #setBinlogFilename(String)
     */
    public String getBinlogFilename() {
        return binlogFilename;
    }

    /**
     * @param binlogFilename binary log filename.
     * Special values are:
     * <ul>
     *   <li>null, which turns on automatic resolution (resulting in the last known binlog and position). This is what
     * happens by default when you don't specify binary log filename explicitly.</li>
     *   <li>"" (empty string), which instructs server to stream events starting from the oldest known binlog.</li>
     * </ul>
     * @see #getBinlogFilename()
     */
    public void setBinlogFilename(String binlogFilename) {
        this.binlogFilename = binlogFilename;
    }

    /**
     * @return binary log position of the next event, 4 by default (which is a position of first event). Note that this
     * value changes with each incoming event.
     * @see #setBinlogPosition(long)
     */
    public long getBinlogPosition() {
        return binlogPosition;
    }

    /**
     * @param binlogPosition binary log position. Any value less than 4 gets automatically adjusted to 4 on connect.
     * @see #getBinlogPosition()
     */
    public void setBinlogPosition(long binlogPosition) {
        this.binlogPosition = binlogPosition;
    }

    /**
     * @return thread id
     */
    public long getConnectionId() {
        return connectionId;
    }

    /**
     * @return GTID set. Note that this value changes with each received GTID event (provided client is in GTID mode).
     * @see #setGtidSet(String)
     */
    public String getGtidSet() {
        synchronized (gtidSetAccessLock) {
            return gtidSet != null ? gtidSet.toString() : null;
        }
    }

    /**
     * @param gtidStr GTID set string (can be an empty string).
     * <p>NOTE #1: Any value but null will switch BinaryLogClient into a GTID mode (this will also set binlogFilename
     * to "" (provided it's null) forcing MySQL to send events starting from the oldest known binlog (keep in mind
     * that connection will fail if gtid_purged is anything but empty (unless
     * {@link #setGtidSetFallbackToPurged(boolean)} is set to true))).
     * <p>NOTE #2: GTID set is automatically updated with each incoming GTID event (provided GTID mode is on).
     * @see #getGtidSet()
     * @see #setGtidSetFallbackToPurged(boolean)
     */
    public void setGtidSet(String gtidStr) {
        if ( gtidStr == null )
            return;

        synchronized (gtidSetAccessLock) {
            logger.info("Enabling GTID");
            this.gtidEnabled = true;

            if (this.binlogFilename == null) {
                this.binlogFilename = "";
            }

            if ( !gtidStr.equals("") ) {
                if ( MariadbGtidSet.isMariaGtidSet(gtidStr) ) {
                    this.gtidSet = new MariadbGtidSet(gtidStr);
                } else {
                    this.gtidSet = new GtidSet(gtidStr);
                }
            }
        }
    }

    /**
     * @see #setGtidSetFallbackToPurged(boolean)
	 * @return whether gtid_purged is used as a fallback
     */
    public boolean isGtidSetFallbackToPurged() {
        return gtidSetFallbackToPurged;
    }

    /**
     * @param gtidSetFallbackToPurged true if gtid_purged should be used as a fallback when gtidSet is set to "" and
     * MySQL server has purged some of the binary logs, false otherwise (default).
     */
    public void setGtidSetFallbackToPurged(boolean gtidSetFallbackToPurged) {
        this.gtidSetFallbackToPurged = gtidSetFallbackToPurged;
    }

    /**
     * @see #setUseBinlogFilenamePositionInGtidMode(boolean)
	 * @return value of useBinlogFilenamePostionInGtidMode
     */
    public boolean isUseBinlogFilenamePositionInGtidMode() {
        return useBinlogFilenamePositionInGtidMode;
    }

    /**
     * @param useBinlogFilenamePositionInGtidMode true if MySQL server should start streaming events from a given
     * {@link #getBinlogFilename()} and {@link #getBinlogPosition()} instead of "the oldest known binlog" when
     * {@link #getGtidSet()} is set, false otherwise (default).
     */
    public void setUseBinlogFilenamePositionInGtidMode(boolean useBinlogFilenamePositionInGtidMode) {
        this.useBinlogFilenamePositionInGtidMode = useBinlogFilenamePositionInGtidMode;
    }

    /**
     * @return true if "keep alive" thread should be automatically started (default), false otherwise.
     * @see #setKeepAlive(boolean)
     */
    public boolean isKeepAlive() {
        return keepAlive;
    }

    /**
     * @param keepAlive true if "keep alive" thread should be automatically started (recommended and true by default),
     * false otherwise.
     * @see #isKeepAlive()
     * @see #setKeepAliveInterval(long)
     */
    public void setKeepAlive(boolean keepAlive) {
        this.keepAlive = keepAlive;
    }

    /**
     * @return "keep alive" interval in milliseconds, 1 minute by default.
     * @see #setKeepAliveInterval(long)
     */
    public long getKeepAliveInterval() {
        return keepAliveInterval;
    }

    /**
     * @param keepAliveInterval "keep alive" interval in milliseconds.
     * @see #getKeepAliveInterval()
     * @see #setHeartbeatInterval(long)
     */
    public void setKeepAliveInterval(long keepAliveInterval) {
        this.keepAliveInterval = keepAliveInterval;
    }

    /**
     * @return number of consecutive failed reconnect attempts after which the "keep alive" thread gives up,
     * 0 (the default) if it retries transient failures indefinitely.
     * @see #setKeepAliveMaxReconnectAttempts(int)
     */
    public int getKeepAliveMaxReconnectAttempts() {
        return keepAliveMaxReconnectAttempts;
    }

    /**
     * Bound the number of consecutive attempts the "keep alive" thread makes to restore a lost connection.
     * <p>
     * By default the keepalive thread retries transient failures indefinitely and reports nothing but a log message, so a
     * connection that can never be restored leaves the client silently idle: no events are delivered, yet
     * no callback fires either, and the application has no way of telling this apart from an idle server
     * (debezium/dbz#1474).
     * <p>
     * When a limit is set, the keepalive thread stops after that many consecutive failed attempts and
     * reports the last failure through
     * {@link LifecycleListener#onReconnectAbandoned(BinaryLogClient, Throwable, int)}, allowing the
     * application to fail fast and re-create the client. The counter is reset by every successful
     * reconnect and by every check that finds the connection healthy. A resume position outside the range
     * of COM_BINLOG_DUMP causes the keepalive thread to give up immediately, regardless of this limit.
     *
     * @param keepAliveMaxReconnectAttempts maximum number of consecutive failed reconnect attempts,
     * 0 to retry transient failures indefinitely.
     * @see #getKeepAliveMaxReconnectAttempts()
     */
    public void setKeepAliveMaxReconnectAttempts(int keepAliveMaxReconnectAttempts) {
        if (keepAliveMaxReconnectAttempts < 0) {
            throw new IllegalArgumentException("keepAliveMaxReconnectAttempts cannot be negative");
        }
        this.keepAliveMaxReconnectAttempts = keepAliveMaxReconnectAttempts;
    }

    /**
     * @return "keep alive" connect timeout in milliseconds.
     * @see #setKeepAliveConnectTimeout(long)
     *
     * @deprecated in favour of {@link #getConnectTimeout()}
     */
    public long getKeepAliveConnectTimeout() {
        return connectTimeout;
    }

    /**
     * @param connectTimeout "keep alive" connect timeout in milliseconds.
     * @see #getKeepAliveConnectTimeout()
    *
     * @deprecated in favour of {@link #setConnectTimeout(long)}
     */
    public void setKeepAliveConnectTimeout(long connectTimeout) {
        this.connectTimeout = connectTimeout;
    }

    /**
     * @return heartbeat period in milliseconds (0 if not set (default)).
     * @see #setHeartbeatInterval(long)
     */
    public long getHeartbeatInterval() {
        return heartbeatInterval;
    }

    /**
     * @param heartbeatInterval heartbeat period in milliseconds.
     * <p>
     * If set (recommended)
     * <ul>
     * <li> HEARTBEAT event will be emitted every "heartbeatInterval".
     * <li> if {@link #setKeepAlive(boolean)} is on then keepAlive thread will attempt to reconnect if no
     *   HEARTBEAT events were received within {@link #setKeepAliveInterval(long)} (instead of trying to send
     *   PING every {@link #setKeepAliveInterval(long)}, which is fundamentally flawed -
     *   https://github.com/shyiko/mysql-binlog-connector-java/issues/118).
     * </ul>
     * Note that when used together with keepAlive heartbeatInterval MUST be set less than keepAliveInterval.
     *
     * @see #getHeartbeatInterval()
     */
    public void setHeartbeatInterval(long heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
    }

    /**
     * @return connect timeout in milliseconds, 3 seconds by default.
     * @see #setConnectTimeout(long)
     */
    public long getConnectTimeout() {
        return connectTimeout;
    }

    /**
     * @param connectTimeout connect timeout in milliseconds.
     * @see #getConnectTimeout()
     */
    public void setConnectTimeout(long connectTimeout) {
        this.connectTimeout = connectTimeout;
    }

    /**
     * @return net_write_timeout in seconds (0 if not set (default)).
     * @see #setNetWriteTimeout(long)
     */
    public long getNetWriteTimeout() {
        return netWriteTimeout;
    }

    /**
     * @param netWriteTimeout net_write_timeout in seconds. Controls how long the server waits for
     * a write to the client to complete. May need to be increased for large data volumes to avoid
     * EOFException. 0 means use server default.
     * @see #getNetWriteTimeout()
     */
    public void setNetWriteTimeout(long netWriteTimeout) {
        this.netWriteTimeout = netWriteTimeout;
    }

    /**
     * @return net_read_timeout in seconds (0 if not set (default)).
     * @see #setNetReadTimeout(long)
     */
    public long getNetReadTimeout() {
        return netReadTimeout;
    }

    /**
     * @param netReadTimeout net_read_timeout in seconds. Controls how long the server waits for
     * a read from the client to complete. May need to be increased for high-latency networks to
     * avoid EOFException. 0 means use server default.
     * @see #getNetReadTimeout()
     */
    public void setNetReadTimeout(long netReadTimeout) {
        this.netReadTimeout = netReadTimeout;
    }

    /**
     * @param eventDeserializer custom event deserializer
     */
    public void setEventDeserializer(EventDeserializer eventDeserializer) {
        if (eventDeserializer == null) {
            throw new IllegalArgumentException("Event deserializer cannot be NULL");
        }
        this.eventDeserializer = eventDeserializer;
    }

    /**
     * @param socketFactory custom socket factory. If not provided, socket will be created with "new Socket()".
     */
    public void setSocketFactory(SocketFactory socketFactory) {
        this.socketFactory = socketFactory;
    }

    /**
     * @param sslSocketFactory custom ssl socket factory
     */
    public void setSslSocketFactory(SSLSocketFactory sslSocketFactory) {
        this.sslSocketFactory = sslSocketFactory;
    }

    /**
     * @param threadFactory custom thread factory. If not provided, threads will be created using simple "new Thread()".
     */
    public void setThreadFactory(ThreadFactory threadFactory) {
        this.threadFactory = threadFactory;
    }


    /**
     * @return true/false depending on whether we've connected to MariaDB.  NULL if not connected.
     */
    public Boolean getMariaDB() {
        if (databaseVersion != null) {
            return databaseVersion.isMariaDb();
        }
        return null;
    }

    public boolean isUseSendAnnotateRowsEvent() {
        return useSendAnnotateRowsEvent;
    }

    public void setUseSendAnnotateRowsEvent(boolean useSendAnnotateRowsEvent) {
        this.useSendAnnotateRowsEvent = useSendAnnotateRowsEvent;
    }

    /**
     * @return the configured MariaDB slave compatibility level, defaults to 4.
     */
    public int getMariaDbSlaveCapability() {
        return mariaDbSlaveCapability;
    }

    /**
     * Set the client's MariaDB slave compatibility level. This only applies when connecting to MariaDB.
     *
     * @param mariaDbSlaveCapability the expected compatibility level
     */
    public void setMariaDbSlaveCapability(int mariaDbSlaveCapability) {
        this.mariaDbSlaveCapability = mariaDbSlaveCapability;
    }

    /**
     * Connect to the replication stream. Note that this method blocks until disconnected.
     * @throws AuthenticationException if authentication fails
     * @throws ServerException if MySQL server responds with an error
     * @throws IOException if anything goes wrong while trying to connect
     * @throws IllegalStateException if binary log client is already connected
     */
    public void connect() throws IOException, IllegalStateException {
        logger.fine(() -> "Trying to connect to " + hostname + ":" + port);
        if (!connectLock.tryLock()) {
            throw new IllegalStateException("BinaryLogClient is already connected");
        }
        boolean notifyWhenDisconnected = false;
        ThreadPoolExecutor preparedKeepAliveExecutor = null;
        Throwable startupFailure = null;
        try {
            ExecutorService reconnectOwner = keepAliveReconnectOwner.get();
            if (reconnectOwner != null && reconnectOwner.isShutdown()) {
                // A keepalive reconnect canceled by disconnect() must not connect. disconnect() shuts the executor
                // down before it takes connectLock, so checking with connectLock held leaves no gap.
                throw new IOException("Keepalive reconnect canceled by disconnect()");
            }
            Callable<Void> cancelDisconnect = null;
            try {
                try {
                    final long startNanos = getCurrentTimeNanos();
                    channel = openChannel();
                    if (connectTimeout > 0 && !isKeepAliveThreadRunning()) {
                        cancelDisconnect = scheduleDisconnectIn(connectTimeout -
                            TimeUnit.NANOSECONDS.toMillis(getCurrentTimeNanos() - startNanos));
                    }
                    if (channel.getInputStream().peek() == -1) {
                        throw new EOFException();
                    }
                } catch (IOException e) {
                    throw new IOException("Failed to connect to MySQL on " + hostname + ":" + port +
                        ". Please make sure it's running.", e);
                }
                GreetingPacket greetingPacket = receiveGreeting();

                resolveDatabaseVersion(greetingPacket);
                tryUpgradeToSSL(greetingPacket);

                new Authenticator(greetingPacket, channel, schema, username, password).authenticate();
                channel.authenticationComplete();

                connectionId = greetingPacket.getThreadId();
                if ("".equals(binlogFilename)) {
                    setupGtidSet();
                }
                if (binlogFilename == null) {
                    fetchBinlogFilenameAndPosition();
                }
                if (binlogPosition < 4) {
                    logger.warning(() -> "Binary log position adjusted from " + binlogPosition + " to " + 4);
                    binlogPosition = 4;
                }
                setupConnection();
                // outside setupConnection(), so that an override of it does not skip the facts
                serverFacts = serverFactsEnabled ?
                    new ServerFactsReader(this::queryRows, databaseVersion).read() : null;
                gtid = null;
                tx = false;
                streamingFromPosition = false;
                eventSeenSinceConnect = false;
                requestBinaryLogStream();
            } catch (IOException e) {
                disconnectChannel();
                throw e;
            } finally {
                if (cancelDisconnect != null) {
                    try {
                        cancelDisconnect.call();
                    } catch (Exception e) {
                        logger.warning(() -> "\"" + e.getMessage() +
                            "\" was thrown while canceling scheduled disconnect call");
                    }
                }
            }
            connected = true;
            notifyWhenDisconnected = true;
            if (logger.isLoggable(Level.INFO)) {
                String position;
                synchronized (gtidSetAccessLock) {
                    position = gtidSet != null ? gtidSet.toString() : binlogFilename + "/" + binlogPosition;
                }
                logger.info("Connected to " + hostname + ":" + port + " at " + position +
                    " (" + (blocking ? "sid:" + serverId + ", " : "") + "cid:" + connectionId + ")");
            }
            try {
                // Publish a stoppable worker before onConnect, but do not let it reconnect during startup.
                if (keepAlive && !isKeepAliveThreadRunning()) {
                    preparedKeepAliveExecutor = prepareKeepAliveThread();
                }
                for (LifecycleListener lifecycleListener : lifecycleListeners) {
                    lifecycleListener.onConnect(this);
                }
                ensureEventDataDeserializer(EventType.ROTATE, RotateEventDataDeserializer.class);
                ensureEventDataDeserializer(EventType.QUERY, QueryEventDataDeserializer.class);
                if (!databaseVersion.isMariaDb()) {
                    ensureEventDataDeserializer(EventType.HEARTBEAT_V2, HeartbeatV2EventDataDeserializer.class);
                } else {
                    // tells whether a transaction follows, with and without GTID
                    ensureEventDataDeserializer(EventType.MARIADB_GTID, MariadbGtidEventDataDeserializer.class);
                }
                synchronized (gtidSetAccessLock) {
                    if (this.gtidEnabled) {
                        ensureGtidEventDataDeserializer();
                    }
                }
                // A listener may enable or disable keepalive, or disconnect the client.
                if (connected && keepAlive) {
                    if (preparedKeepAliveExecutor == null && !isKeepAliveThreadRunning()) {
                        preparedKeepAliveExecutor = prepareKeepAliveThread();
                    }
                    if (preparedKeepAliveExecutor != null) {
                        startKeepAliveThread(preparedKeepAliveExecutor);
                    }
                } else if (preparedKeepAliveExecutor != null) {
                    shutdownKeepAliveExecutor(preparedKeepAliveExecutor);
                }
            } catch (RuntimeException | Error e) {
                startupFailure = e;
                try {
                    disconnectChannel();
                } catch (IOException | RuntimeException | Error cleanupFailure) {
                    if (cleanupFailure != e) {
                        e.addSuppressed(cleanupFailure);
                    }
                }
                // An existing worker owns reconnect retries. Only cancel a worker created by this startup.
                if (preparedKeepAliveExecutor != null) {
                    try {
                        shutdownKeepAliveExecutor(preparedKeepAliveExecutor);
                    } catch (RuntimeException | Error cleanupFailure) {
                        if (cleanupFailure != e) {
                            e.addSuppressed(cleanupFailure);
                        }
                    }
                }
                throw e;
            }
            listenForEventPackets();
        } finally {
            connectLock.unlock();
            if (preparedKeepAliveExecutor != null && preparedKeepAliveExecutor.isShutdown()) {
                awaitKeepAliveThreadTermination(preparedKeepAliveExecutor);
            }
            if (notifyWhenDisconnected) {
                for (LifecycleListener lifecycleListener : lifecycleListeners) {
                    try {
                        lifecycleListener.onDisconnect(this);
                    } catch (RuntimeException | Error e) {
                        if (startupFailure == null) {
                            throw e;
                        }
                        if (e != startupFailure) {
                            startupFailure.addSuppressed(e);
                        }
                    }
                }
            }
        }
    }

    private void resolveDatabaseVersion(GreetingPacket packet) {
        this.databaseVersion = BinaryLogDatabaseVersion.parse(packet.getServerVersion());
        logger.info("Database version: " + this.databaseVersion);
    }

    /**
     * Apply additional options for connection before requesting binlog stream.
     */
    protected void setupConnection() throws IOException {
        ChecksumType checksumType = fetchBinlogChecksum();
        if (checksumType != null) {
            confirmSupportOfChecksum(checksumType);
        }
        setMasterServerId();
        if (heartbeatInterval > 0) {
            enableHeartbeat();
        }
        if (netWriteTimeout > 0) {
            setNetWriteTimeoutOnServer();
        }
        if (netReadTimeout > 0) {
            setNetReadTimeoutOnServer();
        }
    }

    private PacketChannel openChannel() throws IOException {
        Socket socket = socketFactory != null ? socketFactory.createSocket() : new Socket();
        socket.connect(new InetSocketAddress(hostname, port), (int) connectTimeout);
        return new PacketChannel(socket);
    }

    // visible for testing
    Callable<Void> scheduleDisconnectIn(final long timeout) {
        final CountDownLatch connectLatch = new CountDownLatch(1);
        final Thread thread = newNamedThread(() -> {
            try {
                connectLatch.await(timeout, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                logger.log(Level.WARNING, e.getMessage());
            }
            if (connectLatch.getCount() != 0) {
                logger.warning(() -> "Failed to establish connection in " + timeout + "ms. " +
                    "Forcing disconnect.");
                try {
                    disconnectChannel();
                } catch (IOException e) {
                    logger.log(Level.WARNING, e.getMessage());
                }
            }
        }, "blc-disconnect-" + hostname + ":" + port);
        thread.start();
        return () -> {
            connectLatch.countDown();
            thread.join();
            return null;
        };
    }

    protected void checkError(byte[] packet) throws IOException {
        if (packet[0] == (byte) 0xFF /* error */) {
            byte[] bytes = Arrays.copyOfRange(packet, 1, packet.length);
            ErrorPacket errorPacket = new ErrorPacket(bytes);
            throw new ServerException(errorPacket.getErrorMessage(), errorPacket.getErrorCode(),
                errorPacket.getSqlState());
        }
    }

    private GreetingPacket receiveGreeting() throws IOException {
        byte[] initialHandshakePacket = channel.read();
        checkError(initialHandshakePacket);

        return new GreetingPacket(initialHandshakePacket);
    }

    private boolean tryUpgradeToSSL(GreetingPacket greetingPacket) throws IOException {
        int collation = greetingPacket.getServerCollation();

        if (sslMode != SSLMode.DISABLED) {
            boolean serverSupportsSSL = (greetingPacket.getServerCapabilities() & ClientCapabilities.SSL) != 0;
            if (!serverSupportsSSL && (sslMode == SSLMode.REQUIRED || sslMode == SSLMode.VERIFY_CA ||
                sslMode == SSLMode.VERIFY_IDENTITY)) {
                throw new IOException("MySQL server does not support SSL");
            }
            if (serverSupportsSSL) {
                SSLRequestCommand sslRequestCommand = new SSLRequestCommand();
                sslRequestCommand.setCollation(collation);
                channel.write(sslRequestCommand);
                SSLSocketFactory sslSocketFactory =
                    this.sslSocketFactory != null ?
                        this.sslSocketFactory :
                        sslMode == SSLMode.REQUIRED || sslMode == SSLMode.PREFERRED ?
                            DEFAULT_REQUIRED_SSL_MODE_SOCKET_FACTORY :
                            DEFAULT_VERIFY_CA_SSL_MODE_SOCKET_FACTORY;
                channel.upgradeToSSL(sslSocketFactory,
                    sslMode == SSLMode.VERIFY_IDENTITY ? new TLSHostnameVerifier() : null);
                logger.info("SSL enabled");
                return true;
            }
        }
        return false;
    }

    private void enableHeartbeat() throws IOException {
        channel.write(new QueryCommand("set @master_heartbeat_period=" + heartbeatInterval * 1000000));
        byte[] statementResult = channel.read();
        checkError(statementResult);
    }

    private void setNetWriteTimeoutOnServer() throws IOException {
        channel.write(new QueryCommand("set net_write_timeout=" + netWriteTimeout));
        byte[] statementResult = channel.read();
        checkError(statementResult);
    }

    private void setNetReadTimeoutOnServer() throws IOException {
        channel.write(new QueryCommand("set net_read_timeout=" + netReadTimeout));
        byte[] statementResult = channel.read();
        checkError(statementResult);
    }

    private void setMasterServerId() throws IOException {
        channel.write(new QueryCommand("select @@server_id"));
        ResultSetRowPacket[] resultSet = readResultSet();
        if (resultSet.length >= 0) {
            this.masterServerId = Long.parseLong(getNonNullValue(resultSet[0], 0, "@@server_id"));
        }
    }

    protected void requestBinaryLogStream() throws IOException {
        long serverId = blocking ? this.serverId : 0; // http://bugs.mysql.com/bug.php?id=71178
        if ( this.databaseVersion.isMariaDb() )
            requestBinaryLogStreamMaria(serverId);
        else
            requestBinaryLogStreamMysql(serverId);
    }

    private void requestBinaryLogStreamMysql(long serverId) throws IOException {
        Command dumpBinaryLogCommand;
        // MariaDB uses this bit for annotated rows; negotiate it only on supporting MySQL versions.
        int binlogFlags = databaseVersion.isGreaterThanOrEqualTo(8, 0, 28) ?
            DumpBinaryLogCommand.USE_HEARTBEAT_EVENT_V2 : 0;
        synchronized (gtidSetAccessLock) {
            if (this.gtidEnabled) {
                logger.info("Requesting streaming from position filename: " + binlogFilename + ", position: " + binlogPosition + ", GTID set: " + gtidSet);
                dumpBinaryLogCommand = new DumpBinaryLogGtidCommand(serverId,
                    useBinlogFilenamePositionInGtidMode ? binlogFilename : "",
                    useBinlogFilenamePositionInGtidMode ? binlogPosition : 4,
                    gtidSet, binlogFlags);
            } else {
                logger.info("Requesting streaming from position filename: " + binlogFilename + ", position: " + binlogPosition);
                dumpBinaryLogCommand = new DumpBinaryLogCommand(serverId, binlogFilename, binlogPosition, binlogFlags);
            }
        }
        channel.write(dumpBinaryLogCommand);
    }

    protected void requestBinaryLogStreamMaria(long serverId) throws IOException {
        Command dumpBinaryLogCommand;

        /*
            https://jira.mariadb.org/browse/MDEV-225
         */
        channel.write(new QueryCommand("SET @mariadb_slave_capability=" + mariaDbSlaveCapability));
        checkError(channel.read());

        synchronized (gtidSetAccessLock) {
            String gtidStr = (gtidSet != null) ? gtidSet.toString() : null;
            if (this.gtidEnabled && gtidStr != null && !gtidStr.isEmpty()) {
                logger.info(gtidStr);
                channel.write(new QueryCommand("SET @slave_connect_state = '" + gtidStr + "'"));
                checkError(channel.read());
                channel.write(new QueryCommand("SET @slave_gtid_strict_mode = 0"));
                checkError(channel.read());
                channel.write(new QueryCommand("SET @slave_gtid_ignore_duplicates = 0"));
                checkError(channel.read());
                dumpBinaryLogCommand = new DumpBinaryLogCommand(serverId, "", 0L, isUseSendAnnotateRowsEvent());
            } else {
                // gtidSet is null or empty: no known GTID position yet, fall back to binlog file/position
                streamingFromPosition = true;
                dumpBinaryLogCommand = new DumpBinaryLogCommand(serverId, binlogFilename, binlogPosition, isUseSendAnnotateRowsEvent());
            }
        }
        channel.write(dumpBinaryLogCommand);
    }

    protected void ensureEventDataDeserializer(EventType eventType,
             Class<? extends EventDataDeserializer> eventDataDeserializerClass) {
        EventDataDeserializer eventDataDeserializer = eventDeserializer.getEventDataDeserializer(eventType);
        if (eventDataDeserializer.getClass() != eventDataDeserializerClass &&
            eventDataDeserializer.getClass() != EventDataWrapper.Deserializer.class) {
            EventDataDeserializer internalEventDataDeserializer;
            try {
                internalEventDataDeserializer = eventDataDeserializerClass.getDeclaredConstructor().newInstance();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            eventDeserializer.setEventDataDeserializer(eventType,
                new EventDataWrapper.Deserializer(internalEventDataDeserializer,
                    eventDataDeserializer));
        }
    }

    protected void ensureGtidEventDataDeserializer() {
        ensureEventDataDeserializer(EventType.GTID, GtidEventDataDeserializer.class);
        ensureEventDataDeserializer(EventType.QUERY, QueryEventDataDeserializer.class);
        ensureEventDataDeserializer(EventType.MARIADB_GTID, MariadbGtidEventDataDeserializer.class);
        ensureEventDataDeserializer(EventType.MARIADB_GTID_LIST, MariadbGtidListEventDataDeserializer.class);
    }

    // visible for testing
    long getCurrentTimeNanos() {
        return System.nanoTime();
    }

    /**
     * Decides whether the keepalive thread should consider the connection lost and force a reconnect.
     * <p>
     * The event-staleness check is only applied to an established stream. After
     * COM_BINLOG_DUMP(_GTID) the server may spend an arbitrarily long time locating the requested
     * position before it sends the first event or heartbeat (e.g. GTID auto-positioning scans the
     * Previous_gtids header of every binlog file from the newest backward to the resume point).
     * Declaring the connection lost during that phase would tear it down mid-search and restart the
     * search from scratch on reconnect, so a client that is far enough behind would loop forever
     * without ever receiving an event (debezium/dbz#2266). Until the first event of the current
     * connection is seen, the socket is probed with a ping instead — it fails only if the
     * connection is actually broken.
     */
    // visible for testing
    boolean isConnectionLost() {
        if (heartbeatInterval > 0 && eventSeenSinceConnect) {
            return TimeUnit.NANOSECONDS.toMillis(getCurrentTimeNanos() - eventLastSeenNanos) > keepAliveInterval;
        }
        try {
            channel.write(new PingCommand());
            return false;
        } catch (IOException e) {
            return true;
        }
    }

    private ThreadPoolExecutor prepareKeepAliveThread() {
        // Do not use Executors.newSingleThreadExecutor() here. On JDK 21+ it wraps the pool in an
        // AutoShutdownDelegatedExecutorService that registers a Cleaner whose action holds the pool and,
        // through the ThreadFactory below, this client. The Cleaner list is a GC root, so a disconnected
        // client could never be garbage collected (channel and TLS buffers included).
        final ThreadPoolExecutor threadExecutor = new ThreadPoolExecutor(1, 1, 0L,
            TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
            runnable -> {
                Thread thread = newNamedThread(runnable, "blc-keepalive-" + hostname + ":" + port);
                keepAliveThread = thread;
                return thread;
            });
        keepAliveThreadExecutorLock.lock();
        final Thread previousKeepAliveThread = keepAliveThread;
        try {
            if (!threadExecutor.prestartCoreThread()) {
                throw new IllegalStateException("Unable to start keepalive thread");
            }
            keepAliveThreadExecutor = threadExecutor;
        } catch (RuntimeException | Error failure) {
            keepAliveThread = previousKeepAliveThread;
            try {
                threadExecutor.shutdownNow();
            } catch (RuntimeException | Error cleanupFailure) {
                if (cleanupFailure != failure) {
                    failure.addSuppressed(cleanupFailure);
                }
            }
            throw failure;
        } finally {
            keepAliveThreadExecutorLock.unlock();
        }
        return threadExecutor;
    }

    private void startKeepAliveThread(ThreadPoolExecutor executor) {
        keepAliveThreadExecutorLock.lock();
        try {
            if (!executor.isShutdown()) {
                executor.submit(() -> runKeepAlive(executor));
            }
        } finally {
            keepAliveThreadExecutorLock.unlock();
        }
    }

    private void shutdownKeepAliveExecutor(ExecutorService executor) {
        keepAliveThreadExecutorLock.lock();
        try {
            executor.shutdownNow();
        } finally {
            keepAliveThreadExecutorLock.unlock();
        }
    }

    // visible for testing
    void runKeepAlive(ExecutorService threadExecutor) {
        int failedReconnects = 0;
        while (!threadExecutor.isShutdown()) {
            try {
                Thread.sleep(keepAliveInterval);
            } catch (InterruptedException e) {
                // expected in case of disconnect
            }
            if (threadExecutor.isShutdown()) {
                logger.info("threadExecutor is shut down, terminating keepalive thread");
                return;
            }
            try {
                if (!isConnectionLost()) {
                    failedReconnects = 0;
                    continue;
                }
                logger.info("Keepalive: Trying to restore lost connection to " + hostname + ":" + port);
                try {
                    terminateConnect(useNonGracefulDisconnect);
                    if (threadExecutor.isShutdown()) {
                        return;
                    }
                    rewindToTransactionStartIfNeeded();
                    keepAliveReconnectOwner.set(threadExecutor);
                    try {
                        connect(connectTimeout);
                    } finally {
                        keepAliveReconnectOwner.remove();
                    }
                    failedReconnects = 0;
                } catch (Exception ce) {
                    if (threadExecutor.isShutdown()) {
                        return;
                    }
                    failedReconnects++;
                    if (ce instanceof BinlogPositionOutOfRangeException ||
                            (keepAliveMaxReconnectAttempts > 0 && failedReconnects >= keepAliveMaxReconnectAttempts)) {
                        logger.log(Level.SEVERE, "keepalive: Failed to restore connection to " + hostname + ":" +
                            port + " after " + failedReconnects + " attempt(s), giving up", ce);
                        // stop before notifying: the listener is free to call disconnect() and must not find
                        // a keepalive thread that is about to try again
                        threadExecutor.shutdown();
                        notifyReconnectAbandoned(ce, failedReconnects);
                        return;
                    }
                    logger.log(Level.WARNING, "keepalive: Failed to restore connection to " + hostname + ":" + port +
                        " (attempt " + failedReconnects +
                        (keepAliveMaxReconnectAttempts > 0 ? " of " + keepAliveMaxReconnectAttempts : "") +
                        "). Next attempt in " + keepAliveInterval + "ms", ce);
                }
            } catch (Throwable t) {
                if (threadExecutor.isShutdown()) {
                    return;
                }
                // Anything escaping the loop body kills the keepalive thread without a trace - the executor
                // parks it in a Future nobody ever reads - leaving a client that reports itself connected
                // with nothing left to reconnect it (debezium/dbz#1474). The outcome is the same as running
                // out of attempts, so it is reported the same way.
                logger.log(Level.SEVERE, "keepalive: Terminating after an unexpected failure", t);
                threadExecutor.shutdown();
                notifyReconnectAbandoned(t, failedReconnects);
                return;
            }
        }
    }

    private Thread newNamedThread(Runnable runnable, String threadName) {
        Thread thread = threadFactory == null ? new Thread(runnable) : threadFactory.newThread(runnable);
        thread.setName(threadName);
        return thread;
    }

    boolean isKeepAliveThreadRunning() {
        try {
            keepAliveThreadExecutorLock.lock();
            return keepAliveThreadExecutor != null && !keepAliveThreadExecutor.isShutdown();
        } finally {
            keepAliveThreadExecutorLock.unlock();
        }
    }

    /**
     * Connect to the replication stream in a separate thread.
     * @param timeout timeout in milliseconds
     * @throws AuthenticationException if authentication fails
     * @throws ServerException if MySQL server responds with an error
     * @throws IOException if anything goes wrong while trying to connect
     * @throws TimeoutException if client was unable to connect within given time limit
     */
    public void connect(final long timeout) throws IOException, TimeoutException {
        final CountDownLatch countDownLatch = new CountDownLatch(1);
        AbstractLifecycleListener connectListener = new AbstractLifecycleListener() {
            @Override
            public void onConnect(BinaryLogClient client) {
                countDownLatch.countDown();
            }
        };
        registerLifecycleListener(connectListener);
        final AtomicReference<IOException> exceptionReference = new AtomicReference<>();
        final ExecutorService reconnectOwner = keepAliveReconnectOwner.get();
        Runnable runnable = () -> {
            keepAliveReconnectOwner.set(reconnectOwner);
            try {
                setConnectTimeout(timeout);
                connect();
            } catch (IOException e) {
                exceptionReference.set(e);
                countDownLatch.countDown(); // making sure we don't end up waiting whole "timeout"
            } catch (Exception e) {
                exceptionReference.set(new IOException(e)); // method is asynchronous, catch all exceptions so that they are not lost
                countDownLatch.countDown(); // making sure we don't end up waiting whole "timeout"
            } finally {
                keepAliveReconnectOwner.remove();
            }
        };
        newNamedThread(runnable, "blc-" + hostname + ":" + port).start();
        boolean started = false;
        try {
            started = countDownLatch.await(timeout, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            logger.log(Level.WARNING, e.getMessage());
        }
        unregisterLifecycleListener(connectListener);
        if (exceptionReference.get() != null) {
            throw exceptionReference.get();
        }
        if (!started) {
            try {
                // A canceled keepalive reconnect leaves its reader to the disconnect() that canceled it: the reader
                // backs out once it holds connectLock, or that disconnect() closes it. Closing the channel from here
                // could close a connection that the canceling thread has opened since.
                if (reconnectOwner == null || !reconnectOwner.isShutdown()) {
                    terminateConnect();
                }
            } finally {
                throw new TimeoutException("BinaryLogClient was unable to connect in " + timeout + "ms");
            }
        }
    }

    /**
     * @return true if client is connected, false otherwise
     */
    public boolean isConnected() {
        return connected;
    }

    private String fetchGtidPurged() throws IOException {
        channel.write(new QueryCommand("show global variables like 'gtid_purged'"));
        ResultSetRowPacket[] resultSet = readResultSet();
        if (resultSet.length != 0) {
            return getNonNullValue(resultSet[0], 1, "gtid_purged").toUpperCase();
        }
        return "";
    }

    protected void setupGtidSet() throws IOException{
        synchronized (gtidSetAccessLock) {
            if (!this.gtidEnabled)
                return;

            if ( this.databaseVersion.isMariaDb() ) {
                if ( gtidSet == null ) {
                    gtidSet = new MariadbGtidSet("");
                } else if ( !(gtidSet instanceof MariadbGtidSet) ) {
                    throw new RuntimeException("Connected to MariaDB but given a mysql GTID set!");
                }
            } else {
                if ( gtidSet == null && gtidSetFallbackToPurged ) {
                    gtidSet = new GtidSet(fetchGtidPurged());
                } else if ( gtidSet == null ){
                    gtidSet = new GtidSet("");
                } else if ( gtidSet instanceof MariadbGtidSet ) {
                    throw new RuntimeException("Connected to Mysql but given a MariaDB GTID set!");
                }
            }
        }

    }

    private void fetchBinlogFilenameAndPosition() throws IOException {
        ResultSetRowPacket[] resultSet;
        if (!databaseVersion.isMariaDb() && databaseVersion.isGreaterThanOrEqualTo(8, 4)) {
            channel.write(new QueryCommand("show binary log status"));
        } else {
            channel.write(new QueryCommand("show master status"));
        }
        resultSet = readResultSet();
        if (resultSet.length == 0) {
            throw new IOException("Failed to determine binlog filename/position");
        }
        ResultSetRowPacket resultSetRow = resultSet[0];
        binlogFilename = getNonNullValue(resultSetRow, 0, "binary log file");
        binlogPosition = Long.parseLong(getNonNullValue(resultSetRow, 1, "binary log position"));
    }

    /**
     * @return the server's binlog_checksum, or null when the server does not have the variable
     */
    private ChecksumType fetchBinlogChecksum() throws IOException {
        channel.write(new QueryCommand("show global variables like 'binlog_checksum'"));
        ResultSetRowPacket[] resultSet = readResultSet();
        if (resultSet.length == 0) {
            return null;
        }
        return ChecksumType.valueOf(getNonNullValue(resultSet[0], 1, "binlog_checksum").toUpperCase());
    }

    /**
     * @return value of the column
     * @throws IOException if the value is SQL NULL
     */
    private static String getNonNullValue(ResultSetRowPacket row, int index, String name) throws IOException {
        String value = row.getValue(index);
        if (value == null) {
            throw new IOException("Server returned NULL for " + name);
        }
        return value;
    }

    /**
     * Tells the server that the client reads events with checksums, also when binlog_checksum is NONE, as a replica
     * does. The server sends a binary log as it was written, and refuses one written with checksums to a client that
     * has not told it this, so without it the client could not read the binary logs written before binlog_checksum
     * was set to NONE, or after it was set back. The checksum of each binary log comes from its FORMAT_DESCRIPTION
     * event. MySQL 8.0.26 and later read the variable as source_binlog_checksum, earlier versions and MariaDB as
     * master_binlog_checksum.
     */
    private void confirmSupportOfChecksum(ChecksumType checksumType) throws IOException {
        channel.write(new QueryCommand("set @master_binlog_checksum = @@global.binlog_checksum, " +
            "@source_binlog_checksum = @@global.binlog_checksum"));
        byte[] statementResult = channel.read();
        checkError(statementResult);
        eventDeserializer.setChecksumType(checksumType);
    }

    // visible for testing
    void listenForEventPackets() throws IOException {
        // MariaDB has different artificial-event and zero-position semantics (including InnoDB binlogs).
        BinlogPositionTracker positionTracker = Boolean.TRUE.equals(getMariaDB()) ?
            null : new BinlogPositionTracker(binlogPosition);
        ByteArrayInputStream inputStream = channel.getInputStream();
        if (positionTracker != null) {
            inputStream = new MySqlReplicationInputStream(inputStream);
        }
        boolean completeShutdown = false;
        boolean terminalPositionFailureAccepted = false;
        try {
            while (inputStream.peek() != -1) {
                int packetLength = inputStream.readInteger(3);
                inputStream.skip(1); // 1 byte for sequence
                int marker = inputStream.read();
                if (marker == 0xFF) {
                    ErrorPacket errorPacket = new ErrorPacket(inputStream.read(packetLength - 1));
                    throw new ServerException(errorPacket.getErrorMessage(), errorPacket.getErrorCode(),
                        errorPacket.getSqlState());
                }
                if (marker == 0xFE) {
                    if (!blocking) {
                        completeShutdown = true;
                    }
                    break;
                }
                Event event;
                try {
                    ByteArrayInputStream eventInput = inputStream;
                    if (packetLength == MAX_PACKET_LENGTH) {
                        byte[] packet = readPacketSplitInChunks(inputStream, packetLength - 1);
                        eventInput = positionTracker == null ? new ByteArrayInputStream(packet) : new MySqlReplicationInputStream(packet);
                    }
                    event = eventDeserializer.nextEvent(eventInput);
                    if (event == null) {
                        throw new EOFException();
                    }
                } catch (Exception e) {
                    Throwable cause = e instanceof EventDataDeserializationException ? e.getCause() : e;
                    // an event that does not match its checksum changed on the way, so it is handled like a lost
                    // connection instead of being skipped: with keepalive, the client reads it again after reconnecting.
                    // EventChecksumMismatchException is thrown before the event is parsed, so it is never wrapped in
                    // EventDataDeserializationException; the check on `cause` works because cause == e in that case.
                    EventDataDeserializationException failure = e instanceof EventDataDeserializationException dataFailure ?
                        dataFailure : null;
                    EventHeader failedHeader = failure != null ? failure.getEventHeader() : null;
                    EventType failedType = failedHeader != null ? failedHeader.getEventType() : null;
                    boolean positionAnchorFailed = positionTracker != null &&
                        (failedType == EventType.ROTATE || failedType == EventType.HEARTBEAT_V2);
                    boolean completeAnchorDecodeFailure = positionAnchorFailed && failure.isPositionAnchorDecodeFailure();
                    boolean transportAnchorFailure = positionAnchorFailed && failure.isPositionAnchorReadFailure();
                    if (transportAnchorFailure || (!completeAnchorDecodeFailure &&
                        (cause instanceof EOFException || cause instanceof SocketException ||
                            cause instanceof EventChecksumMismatchException))) {
                        throw e;
                    }
                    if (positionTracker != null && failedHeader != null) {
                        if (positionAnchorFailed) {
                            ExecutorService executor = keepAliveThreadExecutor;
                            if (!isConnected() && (executor == null || executor.isShutdown())) {
                                // An explicit disconnect already canceled this reader and its worker.
                                throw e;
                            }
                            terminalPositionFailureAccepted = true;
                            // Do not await a worker that may be waiting for this reader's connectLock.
                            if (executor != null) {
                                shutdownKeepAliveExecutor(executor);
                            }
                        } else {
                            positionTracker.normalizeHeaderPosition(failedHeader);
                        }
                    }
                    if (terminalPositionFailureAccepted) {
                        // Report the same terminal error to every observer, including onCommunicationFailure.
                        for (LifecycleListener listener : lifecycleListeners) {
                            try {
                                listener.onEventDeserializationFailure(this, e);
                            } catch (Exception observerFailure) {
                                logger.log(Level.WARNING, observerFailure, () -> listener + " choked on " + e);
                            }
                        }
                        throw e;
                    }
                    if (isConnected()) {
                        for (LifecycleListener listener : lifecycleListeners) {
                            listener.onEventDeserializationFailure(this, e);
                        }
                    }
                    continue;
                }
                if (isConnected()) {
                    eventLastSeenNanos = getCurrentTimeNanos();
                    eventSeenSinceConnect = true;
                    boolean updatePosition = positionTracker == null || positionTracker.normalizeEventPosition(event);
                    updateNonGtidTransactionStateBeforeEvent(event);
                    updateGtidSet(event);
                    notifyEventListeners(event);
                    if (updatePosition) {
                        updateClientBinlogFilenameAndPosition(event, positionTracker);
                    }
                    updateNonGtidTransactionStateAfterEvent(event);
                }
            }
        } catch (Exception e) {
            if (isConnected() || terminalPositionFailureAccepted) {
                notifyCommunicationFailure(e);
            }
        } catch (Error e) {
            // An Error - e.g. an OutOfMemoryError while assembling an oversized packet, is not covered by
            // the catch above and would terminate the reader thread with nothing but onDisconnect: the
            // application cannot tell a fatal read failure apart from an orderly shutdown and keeps
            // believing streaming is in progress (debezium/dbz#1474). Report it, then let it propagate.
            if (isConnected() || terminalPositionFailureAccepted) {
                notifyCommunicationFailure(new IOException("Binary log reader terminated abnormally", e));
            }
            throw e;
        } finally {
            if (isConnected()) {
                if (completeShutdown) {
                    disconnect(); // initiate complete shutdown sequence (which includes keep alive thread)
                } else {
                    disconnectChannel();
                }
            }
        }
    }

    private byte[] readPacketSplitInChunks(ByteArrayInputStream inputStream, int packetLength) throws IOException {
        byte[] result = inputStream.read(packetLength);
        int chunkLength;
        do {
            chunkLength = inputStream.readInteger(3);
            inputStream.skip(1); // 1 byte for sequence
            result = Arrays.copyOf(result, result.length + chunkLength);
            inputStream.fill(result, result.length - chunkLength, chunkLength);
        } while (chunkLength == Packet.MAX_LENGTH);
        return result;
    }

    private void updateClientBinlogFilenameAndPosition(Event event, BinlogPositionTracker positionTracker) {
        EventHeader eventHeader = event.getHeader();
        EventType eventType = eventHeader.getEventType();
        if (eventType == EventType.ROTATE) {
            RotateEventData rotateEventData = (RotateEventData) EventDataWrapper.internal(event.getData());
            binlogFilename = rotateEventData.getBinlogFilename();
            binlogPosition = rotateEventData.getBinlogPosition();
            return;
        }
        if (eventType == EventType.TABLE_MAP) {
            // On reconnect a new client must replay the table map before the following row event.
            return;
        }
        long nextPosition;
        if (positionTracker != null) {
            // MySQL positions are resolved before event listeners can modify the header.
            nextPosition = positionTracker.getPhysicalPosition();
        } else if (eventHeader instanceof EventHeaderV4 header) {
            nextPosition = header.getNextPosition();
        } else {
            return;
        }
        if (nextPosition > 0) {
            binlogPosition = nextPosition;
        }
    }

    // visible for testing
    void updateNonGtidTransactionStateBeforeEvent(Event event) {
        synchronized (gtidSetAccessLock) {
            if (gtidEnabled && !streamingFromPosition) {
                return;
            }
        }
        if (!(event.getHeader() instanceof EventHeaderV4)) {
            return;
        }
        EventType eventType = event.getHeader().getEventType();
        if (eventType == EventType.ANONYMOUS_GTID || eventType == EventType.MARIADB_GTID) {
            EventHeaderV4 eventHeader = (EventHeaderV4) event.getHeader();
            transactionStartPosition = eventHeader.getPosition();
            transactionStartFilename = binlogFilename;
            if (EventDataWrapper.internal(event.getData()) instanceof MariadbGtidEventData mariadbGtid) {
                tx = !mariadbGtid.isStandalone();
            }
        }
        else if (eventType == EventType.QUERY) {
            QueryEventData queryEventData = (QueryEventData) EventDataWrapper.internal(event.getData());
            if (isTransactionStart(queryEventData.getSql())) {
                tx = true;
                if (transactionStartFilename == null) {
                    EventHeaderV4 eventHeader = (EventHeaderV4) event.getHeader();
                    transactionStartPosition = eventHeader.getPosition();
                    transactionStartFilename = binlogFilename;
                }
            }
        }
    }

    // visible for testing
    void rewindToTransactionStartIfNeeded() {
        String filename = transactionStartFilename;
        if (filename != null) {
            long position = transactionStartPosition;
            logger.info("Keepalive: Replaying incomplete transaction from " +
                filename + "/" + position);
            binlogFilename = filename;
            binlogPosition = position;
        }
    }

    // visible for testing
    void updateNonGtidTransactionStateAfterEvent(Event event) {
        EventType eventType = event.getHeader().getEventType();
        if (eventType == EventType.XID || eventType == EventType.XA_PREPARE ||
            eventType == EventType.TRANSACTION_PAYLOAD) {
            clearNonGtidTransactionState();
        }
        else if (eventType == EventType.QUERY) {
            QueryEventData queryEventData = (QueryEventData) EventDataWrapper.internal(event.getData());
            String sql = queryEventData.getSql();
            if (isTransactionEnd(sql) || (!isTransactionStart(sql) && !tx)) {
                clearNonGtidTransactionState();
            }
        }
    }

    private void clearNonGtidTransactionState() {
        tx = false;
        transactionStartFilename = null;
        transactionStartPosition = 0;
    }

    protected void updateGtidSet(Event event) {
        synchronized (gtidSetAccessLock) {
            if (gtidSet == null) {
                return;
            }
        }
        EventHeader eventHeader = event.getHeader();
        switch(eventHeader.getEventType()) {
            case GTID:
                GtidEventData gtidEventData = (GtidEventData) EventDataWrapper.internal(event.getData());
                gtid = gtidEventData.getMySqlGtid();
                break;
            case GTID_TAGGED:
                GtidTaggedEventData gtidTaggedEventData = (GtidTaggedEventData) EventDataWrapper.internal(event.getData());
                gtid = gtidTaggedEventData.getMySqlGtid();
                break;
            case XID:
            case XA_PREPARE: // ends the group of XA PREPARE, and of XA COMMIT ... ONE PHASE
                commitGtid();
                tx = false;
                break;
            case QUERY:
                QueryEventData queryEventData = (QueryEventData) EventDataWrapper.internal(event.getData());
                String sql = queryEventData.getSql();
                if (sql == null) {
                    break;
                }
                commitGtid(sql);
                break;
            case MARIADB_GTID:
                MariadbGtidEventData mariadbGtidEventData = (MariadbGtidEventData) EventDeserializer.EventDataWrapper.internal(event.getData());
                mariadbGtidEventData.setServerId(eventHeader.getServerId());
                gtid = mariadbGtidEventData.toString();
                // MariaDB does not write BEGIN. The flags tell whether a transaction or a single statement follows.
                tx = !mariadbGtidEventData.isStandalone();
                break;
            case MARIADB_GTID_LIST:
                MariadbGtidListEventData mariadbGtidListEventData = (MariadbGtidListEventData) EventDeserializer.EventDataWrapper.internal(event.getData());
                gtid = mariadbGtidListEventData.getMariaGTIDSet().toString();
                break;
            case TRANSACTION_PAYLOAD:
                commitGtid();
                break;
            default:
        }
    }

    protected void commitGtid(String sql) {
        if (isTransactionStart(sql)) {
            tx = true;
        } else
        if (isTransactionEnd(sql)) {
            commitGtid();
            tx = false;
        } else
        if (!tx) {
            // auto-commit query, likely DDL
            commitGtid();
        }
    }

    private static boolean isTransactionStart(String sql) {
        return "BEGIN".equals(sql) || sql != null && sql.startsWith("XA START ");
    }

    private static boolean isTransactionEnd(String sql) {
        return "COMMIT".equals(sql) || "ROLLBACK".equals(sql);
    }

    private void commitGtid() {
        if (gtid != null) {
            synchronized (gtidSetAccessLock) {
                logger.finest(() -> "Adding GTID " + gtid);
                gtidSet.addGtid(gtid);
            }
        }
    }

    /**
     * Runs a statement that returns a result set, and maps each row by the column names, in any case.
     */
    private List<Map<String, String>> queryRows(String sql) throws IOException {
        channel.write(new QueryCommand(sql));
        List<String> columns = new ArrayList<>();
        List<Map<String, String>> rows = new ArrayList<>();
        for (ResultSetRowPacket resultSetRow : readResultSet(columns)) {
            String[] values = resultSetRow.getValues();
            Map<String, String> row = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            for (int i = 0; i < values.length && i < columns.size(); i++) {
                row.put(columns.get(i), values[i]);
            }
            rows.add(row);
        }
        return rows;
    }

    private ResultSetRowPacket[] readResultSet() throws IOException {
        return readResultSet(null);
    }

    /**
     * @param columnNames list to add the names of the columns to, null to skip the column definitions
     */
    private ResultSetRowPacket[] readResultSet(List<String> columnNames) throws IOException {
        List<ResultSetRowPacket> resultSet = new ArrayList<>();
        byte[] statementResult = channel.read();
        checkError(statementResult);

        for (byte[] bytes; (bytes = channel.read())[0] != (byte) 0xFE /* eof */; ) {
            if (columnNames != null) {
                columnNames.add(new ColumnDefinitionPacket(bytes).getName());
            }
        }
        for (byte[] bytes; (bytes = channel.read())[0] != (byte) 0xFE /* eof */; ) {
            checkError(bytes);
            resultSet.add(new ResultSetRowPacket(bytes));
        }
        return resultSet.toArray(new ResultSetRowPacket[0]);
    }

    /**
     * @return registered event listeners
     */
    public List<EventListener> getEventListeners() {
        return Collections.unmodifiableList(eventListeners);
    }

    /**
     * Register event listener. Note that multiple event listeners will be called in order they
     * where registered.
	 * @param eventListener event listener
     */
    public void registerEventListener(EventListener eventListener) {
        eventListeners.add(eventListener);
    }

    /**
     * Unregister all event listener of specific type.
	 * @param listenerClass event listener class to unregister
     */
    public void unregisterEventListener(Class<? extends EventListener> listenerClass) {
        eventListeners.removeIf(listenerClass::isInstance);
    }

    /**
     * Unregister single event listener.
	 * @param eventListener event listener to unregister
     */
    public void unregisterEventListener(EventListener eventListener) {
        eventListeners.remove(eventListener);
    }

    private void notifyEventListeners(Event event) {
        if (event.getData() instanceof EventDataWrapper) {
            event = new Event(event.getHeader(), ((EventDataWrapper) event.getData()).getExternal());
        }
        for (EventListener eventListener : eventListeners) {
            try {
                eventListener.onEvent(event);
            } catch (Exception e) {
                if (logger.isLoggable(Level.WARNING)) {
                    logger.log(Level.WARNING, eventListener + " choked on " + event, e);
                }
            }
        }
    }

    private void notifyCommunicationFailure(Exception e) {
        for (LifecycleListener lifecycleListener : lifecycleListeners) {
            try {
                lifecycleListener.onCommunicationFailure(this, e);
            } catch (Exception le) {
                logger.log(Level.WARNING, le, () -> lifecycleListener + " choked on " + e);
            }
        }
    }

    private void notifyReconnectAbandoned(Throwable cause, int failedAttempts) {
        for (LifecycleListener lifecycleListener : lifecycleListeners) {
            try {
                lifecycleListener.onReconnectAbandoned(this, cause, failedAttempts);
            } catch (Exception le) {
                logger.log(Level.WARNING, le, () -> lifecycleListener + " choked on " + cause);
            }
        }
    }

    /**
     * @return registered lifecycle listeners
     */
    public List<LifecycleListener> getLifecycleListeners() {
        return Collections.unmodifiableList(lifecycleListeners);
    }

    /**
     * Register lifecycle listener. Note that multiple lifecycle listeners will be called in order they
     * where registered.
	 * @param lifecycleListener lifecycle listener to register
     */
    public void registerLifecycleListener(LifecycleListener lifecycleListener) {
        lifecycleListeners.add(lifecycleListener);
    }

    /**
     * Unregister all lifecycle listener of specific type.
	 * @param listenerClass lifecycle listener class to unregister
     */
    public void unregisterLifecycleListener(Class<? extends LifecycleListener> listenerClass) {
        lifecycleListeners.removeIf(listenerClass::isInstance);
    }

    /**
     * Unregister single lifecycle listener.
	 * @param eventListener lifecycle listener to unregister
     */
    public void unregisterLifecycleListener(LifecycleListener eventListener) {
        lifecycleListeners.remove(eventListener);
    }

    /**
     * Disconnect from the replication stream.
     * Note that this does not cause binlogFilename/binlogPosition to be cleared out.
     * As the result following {@link #connect()} resumes client from where it left off.
     */
    public void disconnect() throws IOException {
        // What this thread connects next is its own request, not the keepalive reconnect it may have been started for.
        keepAliveReconnectOwner.remove();
        logger.fine(() -> "Disconnecting from " + hostname + ":" + port);
        terminateKeepAliveThread();
        terminateConnect();
        // A connect() that was in progress in another thread may have started the keepalive thread after the
        // first call. Left alone, that thread would reconnect the client.
        terminateKeepAliveThread();
    }

    private void terminateKeepAliveThread() {
        ExecutorService executor;
        try {
            keepAliveThreadExecutorLock.lock();
            executor = keepAliveThreadExecutor;
            if (executor == null) {
                return;
            }
            executor.shutdownNow();
        } finally {
            keepAliveThreadExecutorLock.unlock();
        }
        awaitKeepAliveThreadTermination(executor);
    }

    private void awaitKeepAliveThreadTermination(ExecutorService executor) {
        if (Thread.currentThread() == keepAliveThread || connectLock.isHeldByCurrentThread()) {
            // A reader callback can disconnect while a canceled worker still needs connectLock.
            // connect() awaits its prepared executor after releasing that lock instead.
            logger.fine("Not awaiting keepalive termination from its worker or while holding the reader lock");
            return;
        }
        while (!awaitTerminationInterruptibly(executor,
            Long.MAX_VALUE, TimeUnit.NANOSECONDS)) {
            // ignore
        }
    }

    private static boolean awaitTerminationInterruptibly(ExecutorService executorService, long timeout, TimeUnit unit) {
        try {
            return executorService.awaitTermination(timeout, unit);
        } catch (InterruptedException e) {
            return false;
        }
    }

    private void terminateConnect() throws IOException {
        terminateConnect(false);
    }

    private void terminateConnect(boolean force) throws IOException {
        boolean lockAcquired = false;
        do {
            // Check if thread has been interrupted (e.g., by shutdownNow())
            if (Thread.currentThread().isInterrupted()) {
                logger.fine("terminateConnect interrupted, exiting without acquiring lock");
                break;
            }
            disconnectChannel(force);
            lockAcquired = tryLockInterruptibly(connectLock, 1000, TimeUnit.MILLISECONDS);
        } while (!lockAcquired);

        // Only unlock if we actually acquired the lock
        if (lockAcquired) {
            connectLock.unlock();
        }
    }

    private static boolean tryLockInterruptibly(Lock lock, long time, TimeUnit unit) {
        try {
            return lock.tryLock(time, unit);
        } catch (InterruptedException e) {
            // Restore interrupt status so calling code can detect it
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void disconnectChannel() throws IOException {
        disconnectChannel(false);
    }
    private void disconnectChannel(boolean force) throws IOException {
        connected = false;
        if (channel != null && channel.isOpen()) {
            // Always use SO_LINGER(0) for SSL channels: when the SSL session is
            // inconsistent (e.g., after a TLS 1.3 KeyUpdate write failure) the
            // normal graceful shutdown sends a TLS close_notify that can deadlock.
            // SO_LINGER(0) causes an immediate TCP RST on close().
            if (force || channel.isSSL()) {
                channel.setShouldUseSoLinger0();
            }
            channel.close();
        }
    }

    /**
     * {@link BinaryLogClient}'s event listener.
     */
    public interface EventListener {

        void onEvent(Event event);
    }

    /**
     * {@link BinaryLogClient}'s lifecycle listener.
     */
    public interface LifecycleListener {

        /**
         * Called once client has successfully logged in but before started to receive binlog events.
		 * @param client the client that logged in
         */
        void onConnect(BinaryLogClient client);

        /**
         * It's guarantied to be called before {@link #onDisconnect(BinaryLogClient)}) in case of
         * communication failure.
		 * @param client the client that triggered the communication failure
		 * @param ex The exception that triggered the communication failutre
         */
        void onCommunicationFailure(BinaryLogClient client, Exception ex);

        /**
         * Called in case of failed event deserialization. Most events are skipped and streaming continues.
         * A MySQL ROTATE or HEARTBEAT_V2 decoder failure after receiving the complete payload also stops
         * streaming and automatic reconnect, because subsequent positions cannot be trusted. Fix the
         * decoder or data before explicitly reconnecting. Transport I/O failures instead follow
         * the communication-failure and keepalive reconnect path.
		 * @param client the client that failed event deserialization
		 * @param ex The exception that triggered the failutre
         */
        void onEventDeserializationFailure(BinaryLogClient client, Exception ex);

        /**
         * Called upon disconnect (regardless of the reason).
		 * @param client the client that disconnected
         */
        void onDisconnect(BinaryLogClient client);

        /**
         * Called once the "keep alive" thread has stopped trying to restore the connection because the
         * resume position cannot be encoded, {@link BinaryLogClient#setKeepAliveMaxReconnectAttempts(int)}
         * consecutive attempts have failed, or the thread itself terminated on an unexpected failure.
         * No further reconnect will be attempted, so unless the application reconnects the client no more events will be delivered.
         * <p>
         * This is reported after the {@link #onDisconnect(BinaryLogClient)} of the connection that was
         * lost - the client is only known to have given up once that connection is long gone - which is
         * why it is not reported through
         * {@link #onCommunicationFailure(BinaryLogClient, Exception)}, whose contract is the opposite.
         *
         * @param client the client that gave up reconnecting
         * @param cause failure of the last reconnect attempt, or the failure that terminated the "keep
         * alive" thread
         * @param failedAttempts number of consecutive failed reconnect attempts, 0 if the "keep alive"
         * thread terminated before any attempt failed
         */
        default void onReconnectAbandoned(BinaryLogClient client, Throwable cause, int failedAttempts) { }
    }

    /**
     * Default (no-op) implementation of {@link LifecycleListener}.
     */
    public static abstract class AbstractLifecycleListener implements LifecycleListener {

        public void onConnect(BinaryLogClient client) { }

        public void onCommunicationFailure(BinaryLogClient client, Exception ex) { }

        public void onEventDeserializationFailure(BinaryLogClient client, Exception ex) { }

        public void onDisconnect(BinaryLogClient client) { }

        public void onReconnectAbandoned(BinaryLogClient client, Throwable cause, int failedAttempts) { }

    }

}
