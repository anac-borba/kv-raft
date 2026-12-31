(ns kvraft.core
  (:require [clojure.string :as str]
            [jepsen [checker :as checker]
                    [cli :as cli]
                    [client :as client]
                    [control :as c]
                    [db :as db]
                    [generator :as gen]
                    [independent :as independent]
                    [tests :as tests]]
            [jepsen.checker.timeline :as timeline]
            [jepsen.control.util :as cu]
            [jepsen.nemesis.combined :as nc]
            [knossos.model :as model])
  (:import (java.io IOException)
           (java.net ConnectException URI)
           (java.net.http HttpClient HttpClient$Redirect HttpConnectTimeoutException
                          HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers)
           (java.time Duration)))

(def pasta "/opt/kvraft")
(def programa (str pasta "/kvnode"))
(def registro (str pasta "/no.log"))
(def pid (str pasta "/no.pid"))
(def porta 8001)
(def segredo "jepsen")

(defn endereco [no] (str "http://" no ":" porta))

(defn pares [test no]
  (->> (:nodes test)
       (map-indexed (fn [i n] [(inc i) n]))
       (remove (fn [[_ n]] (= n no)))
       (map (fn [[i n]] (str i "=" (endereco n))))
       (str/join ",")))

(defn ligar! [test no]
  (cu/start-daemon! {:logfile registro :pidfile pid :chdir pasta :env {:KVRAFT_SEGREDO segredo}}
                    programa
                    "-id" (inc (.indexOf ^java.util.List (vec (:nodes test)) no))
                    "-addr" (str ":" porta)
                    "-url" (endereco no)
                    "-pares" (pares test no)
                    "-dados" (str pasta "/dados")))

(defn sinal! [qual]
  (c/su (c/exec :killall :-s qual :kvnode (c/lit "||") :true)))

(defn banco []
  (reify
    db/DB
    (setup! [_ test no]
      (c/su
        (c/exec :mkdir :-p pasta)
        (c/upload (:programa test) programa)
        (c/exec :chmod :+x programa)
        (ligar! test no)
        (cu/await-tcp-port porta)))
    (teardown! [_ _ _]
      (c/su
        (cu/stop-daemon! programa pid)
        (c/exec :rm :-rf (str pasta "/dados") registro)))

    db/Kill
    (start! [_ test no] (c/su (ligar! test no)))
    (kill! [_ _ _] (sinal! :KILL))

    db/Pause
    (pause! [_ _ _] (sinal! :STOP))
    (resume! [_ _ _] (sinal! :CONT))

    db/LogFiles
    (log-files [_ _ _] [registro])))

(defn pedir [^HttpClient http no metodo rota corpo]
  (let [r (.send http
                 (-> (HttpRequest/newBuilder (URI/create (str (endereco no) rota)))
                     (.timeout (Duration/ofSeconds 5))
                     (.header "X-Cluster-Segredo" segredo)
                     (.method metodo (if corpo (HttpRequest$BodyPublishers/ofString corpo) (HttpRequest$BodyPublishers/noBody)))
                     (.build))
                 (HttpResponse$BodyHandlers/ofString))]
    {:codigo (.statusCode r) :corpo (str/trim (.body r))}))

(defn falhou
  "Sem líder, nada foi proposto. Em qualquer outra falha, a escrita pode ter entrado."
  [op {:keys [codigo corpo]}]
  (assoc op
         :type (if (or (= :read (:f op)) (str/includes? corpo "sem líder")) :fail :info)
         :error [codigo corpo]))

(defrecord Cliente [http no]
  client/Client
  (open! [this _ no]
    (assoc this :no no :http (-> (HttpClient/newBuilder)
                                 (.connectTimeout (Duration/ofSeconds 1))
                                 (.followRedirects HttpClient$Redirect/NORMAL)
                                 (.build))))
  (setup! [_ _])
  (invoke! [_ _ op]
    (let [[chave valor] (:value op)
          rota (str "/kv/r" chave)]
      (try
        (case (:f op)
          :read (let [{:keys [codigo corpo] :as r} (pedir http no "GET" rota nil)]
                  (case (int codigo)
                    200 (assoc op :type :ok :value (independent/tuple chave (parse-long corpo)))
                    404 (assoc op :type :ok :value (independent/tuple chave nil))
                    (falhou op r)))
          :write (let [r (pedir http no "PUT" rota (str valor))]
                   (if (= 200 (:codigo r)) (assoc op :type :ok) (falhou op r)))
          :cas (let [[antes depois] valor
                     r (pedir http no "POST" "/grupo"
                              (str "{\"op\":\"trocar\",\"chave\":\"r" chave "\",\"antes\":\"" antes "\",\"valor\":\"" depois "\"}"))]
                 (cond
                   (not= 200 (:codigo r)) (falhou op r)
                   (str/includes? (:corpo r) "\"Existe\":true") (assoc op :type :ok)
                   :else (assoc op :type :fail :error :outro-valor))))
        (catch HttpConnectTimeoutException _ (assoc op :type :fail :error :sem-conexao))
        (catch ConnectException _ (assoc op :type :fail :error :sem-conexao))
        (catch IOException e
          (assoc op :type (if (= :read (:f op)) :fail :info) :error (.getSimpleName (class e)))))))
  (teardown! [_ _])
  (close! [_ _]))

(defn ler [_ _] {:type :invoke :f :read :value nil})
(defn gravar [_ _] {:type :invoke :f :write :value (rand-int 5)})
(defn trocar [_ _] {:type :invoke :f :cas :value [(rand-int 5) (rand-int 5)]})

(defn teste [opts]
  (let [db (banco)
        falhas {:db db
                :nodes (:nodes opts)
                :faults #{:partition :kill :pause}
                :partition {:targets [:one :majority :majorities-ring]}
                :kill {:targets [:one :majority :all]}
                :pause {:targets [:one :majority]}
                :interval 6}
        estragos (nc/compose-packages [(nc/partition-package falhas) (nc/db-package falhas)])]
    (merge tests/noop-test
           opts
           {:name "kv-raft"
            :pure-generators true
            :db db
            :client (map->Cliente {})
            :nemesis (:nemesis estragos)
            :checker (checker/compose
                       {:contas (checker/stats)
                        :chaves (independent/checker
                                  (checker/compose
                                    {:linearizavel (checker/linearizable {:model (model/cas-register) :algorithm :linear})
                                     :linha-do-tempo (timeline/html)}))})
            :generator (gen/phases
                         (->> (independent/concurrent-generator
                                5 (range)
                                (fn [_] (->> (gen/mix [ler gravar trocar])
                                             (gen/stagger 1/20)
                                             (gen/process-limit 30)
                                             (gen/limit 200))))
                              (gen/nemesis (:generator estragos))
                              (gen/time-limit (:time-limit opts)))
                         (gen/nemesis (:final-generator estragos)))})))

(defn -main [& args]
  (cli/run! (cli/single-test-cmd {:test-fn teste
                                  :opt-spec [[nil "--programa ARQUIVO" "O kvnode a testar" :default "kvnode"]]})
            args))
