;; jolt.exec.daemon — in-guest exec daemon. Compiled to a standalone native
;; binary with `jolt build -m jolt.exec.daemon -o exec-daemon`, then baked into
;; a (glibc) guest rootfs and booted as the entrypoint.
;;
;; Two protocols share one listener:
;;
;; LEGACY (unchanged): one newline-delimited JSON request per connection:
;;   {"cmd" "echo hi"}        shell form (needs /bin/sh)
;;   {"argv" ["x" "y"]}       direct form (no shell — distroless-safe)
;;   {"cwd" "/" "timeout_ms" N}
;; and one buffered JSON reply {"stdout" "..." "stderr" "..." "exit" N}.
;;
;; STREAMING (jolt.exec.protocol): the first line of a connection carrying
;; "stream":true turns the connection into a multiplexed session. N concurrent
;; streams over one socket; every control/event line carries a stream_id.
;; One writer thread per connection drains a queue and flushes per event;
;; per-stream stdout/stderr pumps, stdin pumps and a waiter produce events.
;; Connection EOF tears down every stream on that connection.
(ns jolt.exec.daemon
  (:require [clojure.data.json :as json]
            [jolt.exec.protocol :as proto])
  (:import [java.net ServerSocket]
           [java.io File BufferedReader InputStreamReader
            BufferedWriter OutputStreamWriter ByteArrayOutputStream]
           [java.util.concurrent LinkedBlockingQueue]))

;;; ---------- legacy protocol (unchanged behavior) ----------

(defn- drain [in]
  (let [baos (ByteArrayOutputStream.)
        buf (byte-array 8192)]
    (loop []
      (let [n (.read in buf)]
        (when (pos? n)
          (.write baos buf 0 n)
          (recur))))
    (String. (.toByteArray baos) "UTF-8")))

(defn- run-request
  [{:strs [cmd argv cwd timeout_ms]}]
  (let [timeout-ms (long (or timeout_ms 30000))
        cwd (or cwd "/")
        argv (if argv (vec argv) ["sh" "-c" cmd])
        pb (ProcessBuilder. (into-array String argv))
        _ (.directory pb (File. cwd))
        proc (.start pb)
        out (future (drain (.getInputStream proc)))
        err (future (drain (.getErrorStream proc)))]
    (if (.waitFor proc timeout-ms java.util.concurrent.TimeUnit/MILLISECONDS)
      {"stdout" @out "stderr" @err "exit" (.exitValue proc)}
      (do
        (.destroyForcibly proc)
        {"stdout" @out "stderr" @err "exit" -1 "timed_out" true}))))

(defn- run-legacy-line [line out]
  (let [resp (run-request (json/read-str line))]
    (.write out (json/write-str resp))
    (.newLine out)
    (.flush out)))

;;; ---------- streaming protocol ----------

(defn- emit!
  "Queue one event line for the connection writer. No-op once the writer is
  dead (host gone) so queues cannot grow without bound."
  [q dead? line]
  (when-not @dead?
    (.put q line)))

(defn- pump-stream
  "Read one process stream to EOF, emitting data events chunk by chunk.
  InputStreamReader decodes UTF-8 across chunk boundaries."
  [in stream-id stream-type q dead?]
  (let [reader (InputStreamReader. in "UTF-8")
        buf (char-array 8192)]
    (try
      (loop []
        (let [n (.read reader buf)]
          (when (pos? n)
            (emit! q dead? (proto/data-event stream-id stream-type
                                             (String. buf 0 n)))
            (recur))))
      (catch Exception _ nil))))

(defn- stdin-pump
  "Consume queued stdin items for one stream: [:bytes b] writes, [:eof] closes
  the process stdin. Items arrive in control-line order, so chunk order is
  preserved even when the pipe would block."
  [q os]
  (try
    (loop []
      (let [[kind payload] (.take q)]
        (if (= :eof kind)
          (try (.close os) (catch Exception _ nil))
          (do (.write os payload)
              (.flush os)))
        (recur)))
    (catch Exception _ nil)))

(defn- launch-stream!
  "Start a process for stream-id and wire up pumps, stdin pump and waiter."
  [sid c streams q dead?]
  (let [raw-cmd (:cmd c)
        argv (if (string? raw-cmd) ["sh" "-c" raw-cmd] (vec raw-cmd))
        pb (ProcessBuilder. (into-array String argv))
        _ (when-let [cwd (:cwd c)] (.directory pb (File. cwd)))
        proc (.start pb)
        stdin-q (LinkedBlockingQueue.)]
    (swap! streams assoc sid {:proc proc :stdin-q stdin-q})
    (emit! q dead? (proto/start-event sid (.pid proc)))
    (let [out-f (future (pump-stream (.getInputStream proc) sid "stdout" q dead?))
          err-f (future (pump-stream (.getErrorStream proc) sid "stderr" q dead?))]
      (future (stdin-pump stdin-q (.getOutputStream proc)))
      ;; waiter: drain both pumps before the exit event so trailing data is
      ;; never reordered behind it.
      (future
        (let [code (.waitFor proc)]
          @out-f
          @err-f
          (emit! q dead? (proto/exit-event sid code))
          (swap! streams dissoc sid))))))

(defn- kill-stream!
  "Force-kill the process behind a stream, if any."
  [st]
  (when-let [proc (:proc st)]
    (try (.destroyForcibly proc) (catch Exception _ nil))))

(defn- dispatch-control!
  "Apply one parsed control line to the connection state."
  [c streams q dead?]
  (let [sid (:stream-id c)]
    (cond
      (:cmd c)
      (when sid (launch-stream! sid c streams q dead?))

      (or (:stdin-b64 c) (:stdin c))
      (when-let [st (get @streams sid)]
        (let [bytes (if-let [b64 (:stdin-b64 c)]
                      (proto/b64-decode b64)
                      (.getBytes ^String (:stdin c) "UTF-8"))]
          (.put (:stdin-q st) [:bytes bytes])))

      (:eof c)
      (when-let [st (get @streams sid)]
        (.put (:stdin-q st) [:eof]))

      (:kill c)
      (when-let [st (get @streams sid)]
        (kill-stream! st))

      (:close c)
      (when-let [st (get @streams sid)]
        (kill-stream! st)
        (swap! streams dissoc sid)))))

(defn- handle-stream-conn [in out first-line]
  (let [q (LinkedBlockingQueue.)
        dead? (atom false)
        streams (atom {})]
    ;; single writer thread: one line per event, flushed per event
    (future
      (loop []
        (let [item (.take q)]
          (when item
            (try
              (doto out (.write item) (.newLine) (.flush))
              (catch Exception _
                (reset! dead? true)))
            (when-not @dead?
              (recur))))))
    (try
      (loop [line first-line]
        (when line
          (let [c (proto/control line)]
            (when c
              (try
                (dispatch-control! c streams q dead?)
                (catch Exception _ nil))))
          (recur (.readLine in))))
      (finally
        ;; connection EOF (or read failure): tear down every stream and stop
        ;; the writer; the caller closes the socket.
        (doseq [st (vals @streams)]
          (kill-stream! st))
        (reset! dead? true)
        (.put q nil)))))

(defn- handle [sock]
  (try
    (let [in (BufferedReader. (InputStreamReader. (.getInputStream sock)))
          line (.readLine in)]
      (cond
        (nil? line) nil
        (let [m (json/read-str line)]
          (boolean (get m "stream")))
        (handle-stream-conn
         in
         (BufferedWriter. (OutputStreamWriter. (.getOutputStream sock)))
         line)
        :else
        (run-legacy-line
         line
         (BufferedWriter. (OutputStreamWriter. (.getOutputStream sock))))))
    (catch Exception _ nil)
    (finally
      (try (.close sock) (catch Exception _ nil)))))

(defn -main [& args]
  (let [port (if (seq args) (Long/parseLong (first args)) 8080)
        server (ServerSocket. port)]
    (binding [*out* *err*]
      (println (str "jolt-exec-daemon listening on " port)))
    (loop []
      (let [sock (.accept server)]
        (future (handle sock))
        (recur)))))
