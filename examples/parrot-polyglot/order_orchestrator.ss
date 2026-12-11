;; Mode B Scheme Actor orchestrating Merak-FSM + Merak DAG + JSON payloads inside one Actor.
;; Corresponding automated verification: MerakParrotPolyglotTest.java

(import (rnrs)
        (parrot actor)
        (merak)
        (merak fsm)
        (merak json))

(define (handle-message msg)
  (let* ((req (json->scheme (utf8->string (message-payload msg))))
         (oid (cdr (assoc "orderId" req)))
         (amt (cdr (assoc "amount" req)))
         (fsm (fsm-lookup "order-flow"))
         (t1  (fsm-fire fsm oid "e-submit" "submit" '()))
         (g   (merak-graph-lookup "fulfil-order"))
         (gr  (merak-graph-run g `((amount . ,amt)) 5000))
         (tot (cdr (assoc 'final-total (cdr (assoc 'price (cdr (assoc 'outputs gr)))))))
         (t2  (fsm-fire fsm oid "e-done" "fulfilled" '())))
    (message "bin:merak.order.Done#v1"
      (string->utf8
        (scheme->json
          `((orderId . ,oid)
            (state . ,(cdr (assoc 'to-state t2)))
            (finalTotal . ,tot)))))))
