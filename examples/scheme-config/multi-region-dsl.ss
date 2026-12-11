;; L1 RESTRICTED_PURE 可计算多区域 Fan-out / Fan-in DAG DSL
;; 在 EngineSecurityPolicy.restrictedPure() 下求值：
;; - 字节码白名单禁用 SET / STORE_LOCAL；库白名单禁用文件/网络/进程 I/O
;; - 通过 Scheme 函数自动生成 N 个区域节点与汇聚边，支持 SHA-256 确定性快照
(import (rnrs base) (rnrs lists))

(define regions '("us" "eu" "ap"))

(define (make-region-node region)
  `((id . ,(string-append "score-" region))
    (type . "scheme-ast")
    (ast . ((import (rnrs base) (rnrs lists))
            (define (execute-node ctx inputs)
              (let ((base (cdr (assq 'base inputs))))
                (list (cons (string->symbol ,(string-append "v-" region))
                            (+ base 10)))))))))

(define merge-node
  '((id . "merge-regions")
    (type . "scheme-ast")
    (ast . ((import (rnrs base) (rnrs lists))
            (define (execute-node ctx inputs)
              (list (cons 'total
                          (+ (cdr (assq 'v-us inputs))
                             (cdr (assq 'v-eu inputs))
                             (cdr (assq 'v-ap inputs))))))))))

`((name . "multi-region-fanout")
  (nodes . ,(append (map make-region-node regions) (list merge-node)))
  (edges . ,(map (lambda (r)
                   `((from . ,(string-append "score-" r))
                     (to . "merge-regions")))
                 regions)))
