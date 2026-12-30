(ns jolt.test.exec-stream
  (:require [jolt.exec.client :as c]
            [clojure.string :as str]))

(def port 8787)
(defn- now [] (System/currentTimeMillis))
(defn- drain-str [q]
  (let [sb (StringBuilder.)]
    (loop []
      (let [x (.poll q)]
        (when (string? x)
          (.append sb x)
          (recur))))
    (str sb)))

(println "== 1. basic stream!: stdout, exit 0")
(let [sess (c/open-session port)
      r (c/stream! sess ["/bin/sh" "-c" "echo hello-stream"])]
  (assert (zero? (:exit r)) (str "exit " (:exit r)))
  (assert (str/includes? (:stdout r) "hello-stream") (:stdout r))
  (c/close-session! sess)
  (println :ok (:stdout r)))

(println "== 2. stderr capture + nonzero exit")
(let [sess (c/open-session port)
      r (c/stream! sess ["/bin/sh" "-c" "echo oops >&2; exit 7"])]
  (assert (= 7 (:exit r)) (str "exit " (:exit r)))
  (assert (str/includes? (:stderr r) "oops"))
  (c/close-session! sess)
  (println :ok :exit (:exit r) :stderr (:stderr r)))

(println "== 3. stdin round-trip over base64 wire + half-close EOF")
(let [sess (c/open-session port)
      h (c/open-stream sess ["/bin/sh" "-c" "cat"])
      {:keys [write-stdin! eof! wait-exit stdout-q]} h
      _ (write-stdin! "line one\n")
      _ (write-stdin! "line two\n")
      _ (eof!)
      exit (wait-exit)
      out (drain-str stdout-q)]
  (assert (zero? exit) (str "exit " exit))
  (assert (= "line one\nline two\n" out) (pr-str out))
  (c/close-session! sess)
  (println :ok :exit exit :out (pr-str out)))

(println "== 4. byte fidelity: arbitrary text in via stdin, out via stdout")
(let [sess (c/open-session port)
      payload "tab\there\nquote\"and'back`slash\\end\nunicode:é中😀\n"
      h (c/open-stream sess ["/bin/sh" "-c" "cat"])
      {:keys [write-stdin! eof! wait-exit stdout-q]} h]
  (write-stdin! payload)
  (eof!)
  (let [exit (wait-exit)
        out (drain-str stdout-q)]
    (assert (zero? exit))
    (assert (= payload out) (pr-str out))
    (c/close-session! sess)
    (println :ok :bytes (= payload out))))

(println "== 5. multiplex: 3 concurrent streams, one connection, no cross-talk")
(let [sess (c/open-session port)
      mk (fn [tag]
           (c/open-stream sess
                          ["/bin/sh" "-c"
                           (str "for i in 1 2 3; do echo " tag "$i; sleep 0.05; done")]))
      hs (map mk ["A-" "B-" "C-"])
      exits (map (fn [h] ((:wait-exit h))) hs)
      outs (map #(drain-str (:stdout-q %)) hs)]
  (assert (every? zero? exits) (pr-str exits))
  (doseq [[tag out] [["A-" (nth outs 0)] ["B-" (nth outs 1)] ["C-" (nth outs 2)]]]
    (assert (= 3 (count (re-seq (re-pattern tag) out)))
            (str tag " expected 3 lines, got " (pr-str out))))
  ;; explicit cross-talk check: each stream saw only its own prefix
  (assert (not (str/includes? (nth outs 0) "B-")) "A saw B")
  (assert (not (str/includes? (nth outs 0) "C-")) "A saw C")
  (assert (not (str/includes? (nth outs 1) "A-")) "B saw A")
  (assert (not (str/includes? (nth outs 2) "A-")) "C saw A")
  (c/close-session! sess)
  (println :ok :exits exits :outs (map pr-str outs)))

(println "== 6. multiplex: stdout-heavy + stderr-heavy streams interleaved")
(let [sess (c/open-session port)
      out-h (c/open-stream sess ["/bin/sh" "-c"
                                 (str "for i in $(seq 1 20); do echo out$i; sleep 0.01; done")])
      err-h (c/open-stream sess ["/bin/sh" "-c"
                                 (str "for i in $(seq 1 20); do echo err$i >&2; sleep 0.01; done")])
      oe ((:wait-exit out-h))
      ee ((:wait-exit err-h))
      out (drain-str (:stdout-q out-h))
      err (drain-str (:stderr-q err-h))]
  (assert (zero? oe) (str "stdout stream exit " oe))
  (assert (zero? ee) (str "stderr stream exit " ee))
  (assert (= 20 (count (re-seq #"(?m)^out" out))))
  (assert (= 20 (count (re-seq #"(?m)^err" err))))
  (assert (not (str/includes? out "err")) "stdout stream saw stderr data")
  (assert (not (str/includes? err "out")) "stderr stream saw stdout data")
  (c/close-session! sess)
  (println :ok :stdout-chunks (count (re-seq #"(?m)^out" out))
           :stderr-chunks (count (re-seq #"(?m)^err" err))))

(println "== 7. stdin + stdout concurrency on two streams of one connection")
(let [sess (c/open-session port)
      s1 (c/open-stream sess ["/bin/sh" "-c" "cat"])
      s2 (c/open-stream sess ["/bin/sh" "-c" "while read l; do echo \"got:$l\"; done"])
      _ ((:write-stdin! s1) "ping\n")
      _ ((:eof! s1))
      _ ((:write-stdin! s2) "pong\n")
      _ ((:eof! s2))
      e1 ((:wait-exit s1))
      e2 ((:wait-exit s2))
      o1 (drain-str (:stdout-q s1))
      o2 (drain-str (:stdout-q s2))]
  (assert (zero? e1) (str "s1 " e1))
  (assert (zero? e2) (str "s2 " e2))
  (assert (= "ping\n" o1) (pr-str o1))
  (assert (= "got:pong\n" o2) (pr-str o2))
  (c/close-session! sess)
  (println :ok :s1 (pr-str o1) :s2 (pr-str o2)))

(println "== 8. kill: host-close kills the process")
(let [sess (c/open-session port)
      h (c/open-stream sess ["/bin/sh" "-c" "sleep 30"])
      _ (Thread/sleep 200)
      _ ((:kill! h))
      exit ((:wait-exit h))]
  (assert (and exit (not= 0 exit)) (str "expected nonzero exit, got " exit))
  (c/close-session! sess)
  (println :ok :exit exit))

(println "== 9. connection close wakes blocked reader; streams get sentinels")
(let [sess (c/open-session port)
      h (c/open-stream sess ["/bin/sh" "-c" "sleep 30"])
      t0 (now)
      _ (future (Thread/sleep 200) (c/close-session! sess))
      exit ((:wait-exit h))
      dt (- (now) t0)]
  (assert (nil? exit) (str "expected nil exit on conn close, got " exit))
  (assert (< dt 5000) (str "close did not wake reader quickly: " dt "ms"))
  (println :ok :wake-ms dt))

(println "== 10. incremental delivery: chunks arrive before exit, in order")
(let [sess (c/open-session port)
      stamps (atom [])
      h (c/open-stream sess ["/bin/sh" "-c" "echo first; sleep 0.4; echo second"]
                       :on-stdout (fn [s] (swap! stamps conj {:t (now) :s s})))
      exit ((:wait-exit h))]
  (assert (zero? exit))
  (assert (= 2 (count @stamps)) (pr-str @stamps))
  (let [[a b] @stamps]
    (assert (str/includes? (:s a) "first"))
    (assert (str/includes? (:s b) "second"))
    (assert (>= (- (:t b) (:t a)) 200)
            (str "chunks not incremental: gap " (- (:t b) (:t a)) "ms")))
  (c/close-session! sess)
  (println :ok :gap-ms (- (:t (nth @stamps 1)) (:t (nth @stamps 0)))))

(println "== 11. legacy protocol still works alongside streaming")
(let [r (c/sh port "echo legacy-ok")]
  (assert (zero? (:exit r)))
  (assert (str/includes? (:stdout r) "legacy-ok"))
  (println :ok (:stdout r)))

(println "jolt-exec streaming OK")
