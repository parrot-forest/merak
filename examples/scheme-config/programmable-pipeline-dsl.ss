;; L1 RESTRICTED_PURE: Programmable Scheme DSL generating a full schemaVersion=1 Merak GraphDocument.
;; Demonstrates Lisp "code-as-data": helper functions + map generate regional nodes, retry policies,
;; bindings, and a final inline scheme-ast fan-in aggregator that compiles via GraphDocumentCompiler.
(let* ((regions '("us-east" "eu-west" "ap-south"))
       (make-region-node
         (lambda (region)
           `((id . ,(string-append "fetch-" region))
             (depends-on . ())
             (tasks . (((type . "region.quote")
                        (version . "1")
                        (config . ((region . ,region)
                                   (basePrice . 100))))))
             (execution-policy
               . ((attempt-timeout-millis . 3000)
                  (retry . ((max-attempts . 2)
                            (initial-backoff-millis . 5)
                            (max-backoff-millis . 20)
                            (retry-on . ("TRANSIENT")))))))))
       (region-nodes (map make-region-node regions))
       (region-ids (map (lambda (r) (string-append "fetch-" r)) regions))
       (agg-bindings
         (map (lambda (r)
                `(,r . ((from . "output")
                        (node . ,(string-append "fetch-" r))
                        (key . "price"))))
              regions))
       (aggregator
         `((id . "aggregate")
           (depends-on . ,region-ids)
           (input-bindings . ,agg-bindings)
           (tasks . (((scheme-ast
                        (define (execute-node ctx inputs)
                          (let ((total (+ (cdr (assq 'us-east inputs))
                                          (cdr (assq 'eu-west inputs))
                                          (cdr (assq 'ap-south inputs)))))
                            `((totalPrice . ,total)))))))))))
  `((schema-version . 1)
    (output-mapping . ((totalPrice . ((from . "output")
                                      (node . "aggregate")
                                      (key . "totalPrice")))))
    (nodes . ,(append region-nodes (list aggregator)))))
