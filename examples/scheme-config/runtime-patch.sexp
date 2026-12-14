;; L0 DATA_ONLY: Full Merak structural GraphPatch in idiomatic Scheme S-Expression.
;; Parsed via GraphPatch.parse(sexp, SchemeGraphCodec.dataOnly()) and compiled by GraphDocumentCompiler.
((patch-version . 1)
 (operations
   . (((op . "add-node")
       (node . ((id . "audit")
                (depends-on . ("enrich"))
                (input-bindings . ((amount . ((from . "output")
                                              (node . "enrich")
                                              (key . "finalAmount")))))
                (tasks . (((type . "order.audit")
                           (version . "1")
                           (config . ((channel . "compliance"))))))))))))
