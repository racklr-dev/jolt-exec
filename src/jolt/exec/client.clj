;; jolt.exec.client — talk to a jolt-exec daemon.
;;
;; Legacy protocol (unchanged): one newline-delimited JSON request per
;; connection, one buffered JSON response, then close — see exec/sh/run.
;;
;; Streaming protocol (jolt.exec.protocol): one connection carries N
;; concurrent streams, multiplexed by stream_id from day one. open-session
;; returns a session handle; open-stream starts one stream on it. A single
;; reader thread demuxes event lines into per-stream queues and callbacks.
(ns jolt.exec.client
  (:require [clojure.data.json :as json]
            [jolt.exec.protocol :as proto])
  (:import [java.net Socket]
           [java.io BufferedReader InputStreamReader BufferedWriter
            OutputStreamWriter]
           [java.util Base64]
           [java.util.concurrent LinkedBlockingQueue]))

;;; ---------- legacy protocol ----------

(defn exec
  "Send one request map and return {:stdout :stderr :exit}. request: a shell
  form {:cmd ...} or a direct form {:argv [...]}, plus :cwd and :timeout_ms."
  ([port request] (exec "127.0.0.1" port request))
  ([host port request]
   (let [s (Socket. host port)
         out (BufferedWriter. (OutputStreamWriter. (.getOutputStream s)))
         in (BufferedReader. (InputStreamReader. (.getInputStream s)))]
     (try
       (.write out (json/write-str request))
       (.newLine out)
       (.flush out)
       (let [resp (json/read-str (.readLine in))]
         {:stdout (or (get resp "stdout") "")
          :stderr (or (get resp "stderr") "")
          :exit (get resp "exit")})
       (finally (.close s))))))

(defn sh
  "Run a shell command string via the daemon (guest must have /bin/sh)."
  [port cmd & {:keys [cwd timeout-ms] :or {cwd "/" timeout-ms 30000}}]
  (exec port {"cmd" cmd "cwd" cwd "timeout_ms" timeout-ms}))

(defn run
  "Run a direct argv vector via the daemon (no shell needed — distroless-safe)."
  [port argv & {:keys [cwd timeout-ms] :or {cwd "/" timeout-ms 30000}}]
  (exec port {"argv" (vec argv) "cwd" cwd "timeout_ms" timeout-ms}))

;;; ---------- streaming protocol ----------

(defn- b64-encode
  "base64-encode a string. The shim's getEncoder/.encodeToString is verified;
  its .decode is NOT, so decoding lives in jolt.exec.protocol/b64-decode."
  ^String [^String s]
  (.encodeToString (Base64/getEncoder) (.getBytes s "UTF-8")))

(defn open-session-on
  "Build a multiplexed streaming session over ANY byte transport: `in`/`out`
  are the connection's read/write streams and `close!` is a zero-arg fn that
  closes the transport — closing it must wake the demux reader, which then
  tears down every stream. open-session (TCP) is this over a Socket;
  jolt-microvm's vsock transport passes streams over a unix fd. Returns the
  session handle documented on open-session, minus :conn (the transport's own
  handle, if any, stays with the caller)."
  [in out close!]
  (let [streams (atom {})
        next-id (atom 0)
        closed? (atom false)
        send! (fn [line]
                (locking out
                  (.write out line)
                  (.newLine out)
                  (.flush out)))
        deliver! (fn [st qkey cbkey payload]
                   (let [q (get st qkey)]
                     (.put q payload)
                     (when-let [cb (get st cbkey)]
                       (try (cb payload) (catch Exception _ nil)))))
        reader (future
                (try
                  (loop []
                    (when-let [line (.readLine in)]
                      (when-let [ev (proto/event line)]
                        (when-let [st (get @streams (:stream-id ev))]
                          (case (:type ev)
                            "start" nil
                            "stdout" (deliver! st :stdout-q :on-stdout (:data ev))
                            "stderr" (deliver! st :stderr-q :on-stderr (:data ev))
                            "exit" (do
                                     (.put (:exit-q st) (:exit ev))
                                     (when-let [cb (:on-exit st)]
                                       (try (cb (:exit ev))
                                            (catch Exception _ nil))))
                            nil)))
                    (recur)))
                  (catch Exception _ nil)
                  (finally
                    ;; wake every waiting consumer exactly once
                    (doseq [st (vals @streams)]
                      (.put (:stdout-q st) :conn-closed)
                      (.put (:stderr-q st) :conn-closed)
                      (.put (:exit-q st) nil)))))]
    {:out out
     :streams streams
     :next-id next-id
     :closed? closed?
     :send! send!
     :reader reader
     :close-session! (fn []
                       (reset! closed? true)
                       (try (close!) (catch Exception _ nil))
                       @reader)}))

(defn open-session
  "Open one multiplexed streaming session to the daemon. Returns a session
  handle:

    {:conn            the socket
     :streams         atom: stream-id -> stream state
     :next-id         atom counter for stream ids
     :closed?         atom flag
     :send!           (fn [line]) thread-safe control-line writer
     :reader          future of the demux reader thread
     :close-session!  close the socket (wakes the reader, tears down all
                      streams guest-side) and return when the reader exits}

  The reader thread demuxes event lines by stream_id: stdout/stderr chunks
  are pushed onto the stream's queues and/or delivered to its callbacks;
  exit codes onto :exit-q. When the connection dies, every surviving stream
  gets :conn-closed on its stdout/stderr queues and nil on its exit queue."
  ([port] (open-session "127.0.0.1" port))
  ([host port]
   (let [s (Socket. host port)
         h (open-session-on (BufferedReader. (InputStreamReader. (.getInputStream s)))
                            (BufferedWriter. (OutputStreamWriter. (.getOutputStream s)))
                            #(.close s))]
     (assoc h :conn s))))

(defn close-session!
  "Close an open session: closes the socket (waking the demux reader, which
  tears down every stream guest-side) and returns when the reader exits."
  [session]
  ((:close-session! session)))

(defn open-stream
  "Start one streaming process on an open session and return its handle:

    {:stream-id       \"s1\", \"s2\", ...
     :stdout-q        queue of stdout chunk strings (:conn-closed sentinel)
     :stderr-q        queue of stderr chunk strings (:conn-closed sentinel)
     :exit-q          queue of one exit code (nil if the connection died)
     :write-stdin!    (fn [s]) send a stdin chunk (base64 on the wire)
     :write-stdin-raw! (fn [s]) send a raw stdin chunk (only if the guest's
                         Base64 decode is verified — prefer write-stdin!)
     :eof!            half-close stdin
     :kill!           force-kill the process
     :close!          tear the stream down (kill + forget)
     :wait-exit       block for the exit code (nil if connection died)
     :poll-stdout     non-blocking take (nil when empty)
     :poll-stderr     non-blocking take (nil when empty)}

  cmd is a vector of argv strings (direct form, distroless-safe); optional
  :cwd. Optional callbacks :on-stdout :on-stderr :on-exit are invoked on the
  reader thread."
  [session cmd & {:keys [cwd on-stdout on-stderr on-exit]}]
  (when @(:closed? session)
    (throw (IllegalStateException. "session is closed")))
  (let [sid (str "s" (swap! (:next-id session) inc))
        stdout-q (LinkedBlockingQueue.)
        stderr-q (LinkedBlockingQueue.)
        exit-q (LinkedBlockingQueue.)]
    (swap! (:streams session) assoc sid
           {:stdout-q stdout-q :stderr-q stderr-q :exit-q exit-q
            :on-stdout on-stdout :on-stderr on-stderr :on-exit on-exit})
    ((:send! session) (proto/stream-request sid cmd cwd))
    {:stream-id sid
     :stdout-q stdout-q
     :stderr-q stderr-q
     :exit-q exit-q
     :write-stdin! (fn [s] ((:send! session)
                             (proto/stdin-request sid (b64-encode s))))
     :write-stdin-raw! (fn [s] ((:send! session)
                                 (proto/stdin-raw-request sid s)))
     :eof! (fn [] ((:send! session) (proto/eof-request sid)))
     :kill! (fn [] ((:send! session) (proto/kill-request sid)))
     :close! (fn []
               ((:send! session) (proto/close-request sid))
               (swap! (:streams session) dissoc sid))
     :wait-exit (fn [] (.take exit-q))
     :poll-stdout (fn [] (.poll stdout-q))
     :poll-stderr (fn [] (.poll stderr-q))}))

(defn stream!
  "Convenience: run cmd on the session to completion and return
  {:stdout :stderr :exit} (strings concatenated across chunks). The daemon
  guarantees the exit event is flushed after every data event of that
  stream, so taking the exit code first and then draining the queues is
  race-free. For interactive use, keep the handle from open-stream instead."
  [session cmd & {:keys [cwd]}]
  (let [h (open-stream session cmd :cwd cwd)
        exit (.take (:exit-q h))
        drain (fn [q]
                (let [sb (StringBuilder.)]
                  (loop []
                    (let [c (.poll q)]
                      (when (string? c)
                        (.append sb c)
                        (recur))))
                  (str sb)))]
    {:stdout (drain (:stdout-q h))
     :stderr (drain (:stderr-q h))
     :exit exit}))
