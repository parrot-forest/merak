;; Parrot Wire 1.0 远程受限求值请求示例
;; typeKey: "bin:merak.eval.Run#v1+datum"
;; target:  "/user/merak-eval"
;;
;; 特点：
;; 1. program 直接传输 AST 列表（无需 JSON 双重转义）
;; 2. 精确有理数 1/10 + 2/10 = 3/10 零浮点误差透传
;; 3. 服务端按 EngineSecurityPolicy 字节码白名单 + 指令预算 + 墙钟超时强保护执行
((profile . "L1-COMPUTE")
 (program . ((import (rnrs base) (rnrs lists))
             (define (calc-pricing input)
               (let ((price (cdr (assq 'price input)))
                     (tax   (cdr (assq 'tax-rate input))))
                 (list (cons 'subtotal price)
                       (cons 'tax (* price tax))
                       (cons 'total (+ price (* price tax))))))))
 (entry . "calc-pricing")
 (input . ((price . 100) (tax-rate . 1/10)))
 (timeoutMs . 200))
