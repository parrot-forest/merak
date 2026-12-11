;; L0 DATA_ONLY 静态 Merak DAG 配置（零 eval，仅由 Reader.readDatum 解析）
;; 支持在同一张 DAG 中无缝混编 Java 节点与内联 scheme-ast 节点
((name . "order-risk-pipeline")
 (nodes . (
   ((id . "fetch-order")
    (type . "java-node")
    (ref . "order-loader"))
   ((id . "score-risk")
    (type . "scheme-ast")
    (ast . ((import (rnrs base) (rnrs lists))
            (define (execute-node ctx inputs)
              (let ((amount (cdr (assq 'amount inputs))))
                (list (cons 'risk-score (if (> amount 1000) 85 15))
                      (cons 'high-risk (> amount 1000))))))))
   ((id . "decide")
    (type . "scheme-ast")
    (ast . ((import (rnrs base) (rnrs lists))
            (define (execute-node ctx inputs)
              (let ((high (cdr (assq 'high-risk inputs))))
                (list (cons 'decision (if high "MANUAL_REVIEW" "AUTO_APPROVE"))))))))))
 (edges . (
   ((from . "fetch-order") (to . "score-risk"))
   ((from . "score-risk")  (to . "decide")))))
