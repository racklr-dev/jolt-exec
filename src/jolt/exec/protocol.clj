(ns jolt.exec.protocol
  "Streaming wire format for the jolt-exec daemon.

  Legacy (pre-streaming) protocol: one request per connection, one buffered
  response `{\"stdout\":...,\"stderr\":...,\"exit\":...}`. Kept unchanged.

  Streaming protocol: one connection carries N concurrent streams. Every
  control line (host -> guest) and every event line (guest -> host) carries
  a `stream_id`, multiplexed from day one so path (b) (warm vsock sessions)
  needs no protocol break later.

  Control lines (host -> guest):
    {\"stream\":true,\"stream_id\":\"s1\",\"cmd\":[\"ls\",\"-l\"]}     start
    {\"stream\":true,\"stream_id\":\"s1\",\"stdin-b64\":\"...\"}     stdin chunk (b64)
    {\"stream\":true,\"stream_id\":\"s1\",\"stdin\":\"raw text\"}   stdin chunk (only if the
                                                                     Base64 shim is gated out)
    {\"stream\":true,\"stream_id\":\"s1\",\"eof\":true}            half-close stdin
    {\"stream\":true,\"stream_id\":\"s1\",\"kill\":true}            kill the process
    {\"stream\":true,\"stream_id\":\"s1\"}                          close/tear down stream

  Event lines (guest -> host):
    {\"type\":\"start\",\"stream_id\":\"s1\",\"pid\":123}
    {\"type\":\"stdout\",\"stream_id\":\"s1\",\"data\":\"...\"}
    {\"type\":\"stderr\",\"stream_id\":\"s1\",\"data\":\"...\"}
    {\"type\":\"exit\",\"stream_id\":\"s1\",\"exit\":0}

  Event lines are flushed per event; no batching. All functions here are pure
  string -> string / string -> map so they can be unit-tested without sockets.

  Wire notes verified against the jolt json shim: write-str accepts keyword
  keys (serialized as strings); read-str returns string keys; malformed JSON
  throws, so blank lines must be guarded before decoding."
  {:author "racklr-agent"}
  (:require [clojure.data.json :as json]))

;;; ---------- event constructors (guest -> host) ----------

(defn start-event
  "start event: process spawned with pid."
  [stream-id pid]
  (json/write-str {:type "start" :stream_id stream-id :pid pid}))

(defn data-event
  "stdout or stderr chunk."
  [stream-id stream-type data]
  (assert (contains? #{"stdout" "stderr"} stream-type)
          (str "stream-type must be stdout|stderr, got " stream-type))
  (json/write-str {:type stream-type :stream_id stream-id :data data}))

(defn exit-event
  "exit event: process finished, exit = exit code."
  [stream-id exit-code]
  (json/write-str {:type "exit" :stream_id stream-id :exit exit-code}))

;;; ---------- event parsing ----------

(defn event
  "Parse one event line into {:type :stream-id :pid :data :exit}.
  Returns nil for blank lines. Throws on malformed JSON."
  [line]
  (when (and line (not= "" line))
    (let [m (json/read-str line)]
      (when-let [t (get m "type")]
        {:type t
         :stream-id (get m "stream_id")
         :pid (get m "pid")
         :data (get m "data")
         :exit (get m "exit")}))))

;;; ---------- control line constructors (host -> guest) ----------

(defn stream-request
  "Start a streaming request: cmd is a vector of argv strings (direct form,
  distroless-safe). Optional cwd."
  ([stream-id cmd] (stream-request stream-id cmd nil))
  ([stream-id cmd cwd]
   (json/write-str (if cwd
                     {:stream true :stream_id stream-id :cmd (vec cmd) :cwd cwd}
                     {:stream true :stream_id stream-id :cmd (vec cmd)}))))

(defn stdin-request
  "Send a stdin chunk as a base64 string (wire-safe)."
  [stream-id b64]
  (json/write-str {:stream true :stream_id stream-id :stdin-b64 b64}))

(defn stdin-raw-request
  "Send a raw stdin chunk (only for guests where the Base64 shim is verified)."
  [stream-id text]
  (json/write-str {:stream true :stream_id stream-id :stdin text}))

(defn eof-request
  "Half-close stdin for a stream."
  [stream-id]
  (json/write-str {:stream true :stream_id stream-id :eof true}))

(defn kill-request
  "Ask the daemon to kill the process behind a stream."
  [stream-id]
  (json/write-str {:stream true :stream_id stream-id :kill true}))

(defn close-request
  "Tear down a stream (no process behind it may remain)."
  [stream-id]
  (json/write-str {:stream true :stream_id stream-id}))

;;; ---------- control line parsing ----------

(defn control
  "Parse one control line into a map with :cmd / :stdin-b64 / :stdin / :eof /
  :kill / :close / :stream-id. Returns nil for blank lines. Throws on
  malformed JSON. :close is true when the line carries no action field."
  [line]
  (when (and line (not= "" line))
    (let [m (json/read-str line)
          cmd (get m "cmd")
          b64 (get m "stdin-b64")
          stdin (get m "stdin")
          eof (get m "eof")
          kill (get m "kill")]
      {:cmd cmd
       :stdin-b64 b64
       :stdin stdin
       :eof eof
       :kill kill
       :close (and (nil? cmd) (nil? b64) (nil? stdin)
                   (not eof) (not kill))
       :stream-id (get m "stream_id")})))

(defn stream-id-of
  "stream_id carried by a control line (nil if absent or blank)."
  [line]
  (:stream-id (control line)))

;;; ---------- pure Base64 (guest-side decode) ----------
;; The jolt java.util.Base64 shim's .decode throws ClassCastException (verified
;; on jolt 0.8.34), while getEncoder/.encodeToString works. So the host
;; encodes stdin chunks with the shim and the daemon decodes with this pure
;; function — no shim dependency on the guest side.

(def ^:private b64-alphabet
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/")

(def ^:private b64-idx
  (into {} (map (fn [c i] [c i]) (seq b64-alphabet) (range 64))))

(defn b64-decode
  "Pure base64 decode, whitespace-insensitive and padding-tolerant:
  string -> byte[]. Invalid characters are skipped."
  [s]
  (let [clean (apply str (remove #{\newline \return \space \tab} s))
        out (java.io.ByteArrayOutputStream.)]
    (loop [chars (seq clean) bits 0 nbits 0]
      (if (seq chars)
        (let [c (first chars)
              v (get b64-idx c)]
          (if (nil? v)
            (recur (rest chars) bits nbits)
            (let [bits (bit-or (bit-shift-left bits 6) v)
                  nbits (+ nbits 6)]
              (if (>= nbits 8)
                (do (.write out (bit-and
                                  (bit-shift-right bits (- nbits 8))
                                  0xFF))
                    (recur (rest chars)
                           (bit-and bits (dec (bit-shift-left 1 (- nbits 8))))
                           (- nbits 8)))
                (recur (rest chars) bits nbits)))))
        (.toByteArray out)))))
