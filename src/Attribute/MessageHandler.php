<?php

namespace GenAI\Messaging\Attribute;

use GenAI\Di\Component;

/**
 * Marks a class as the handler for a topic, e.g. #[MessageHandler('orders.created')].
 * The class must declare a public handle() method — it receives the decoded message
 * body (and the GenAI\Messaging\MessageEvent as an optional 2nd arg). The messaging
 * twin of #[Controller] / #[Command].
 *
 *   #[MessageHandler('orders.created')]
 *   class SendOrderEmail {
 *       public function __construct(Mailer $mailer) { ... }   // autowired like any bean
 *       public function handle($message, $event = null) { ... }
 *   }
 *
 * Extends GenAI\Di\Component, so the di ComponentProcessor registers the handler as
 * an autowired bean (it can depend on services), and the MessageHandlerProcessor adds
 * it to the compiled consumers.php (queue => handler).
 *
 * Build-time only (PHP 8); a comment on the PHP 5.3 runtime.
 */
#[\Attribute(\Attribute::TARGET_CLASS)]
class MessageHandler extends Component
{
    public function __construct(
        public string $topic
    ) {
    }
}
