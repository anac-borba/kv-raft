(defproject kvraft-jepsen "0.1.0"
  :description "Testa o KV Raft com o Jepsen"
  :license {:name "MIT"}
  :dependencies [[org.clojure/clojure "1.12.0"]
                 [jepsen "0.3.9"]]
  :main kvraft.core
  :jvm-opts ["-Xmx6g" "-Djava.awt.headless=true" "-server"])
