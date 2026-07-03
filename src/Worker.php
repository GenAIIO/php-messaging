<?php

namespace GenAI\Messaging;

use GenAI\Container\Container;

/**
 * The queue-consumer front: pulls messages off the app's Consumer (provider) and
 * dispatches each to its #[MessageHandler] bean. The messaging twin of
 * GenAI\Web\Dispatcher and GenAI\Console\Console — it resolves the Consumer and the
 * handlers from the SAME compiled container, so a worker shares the app's services
 * and config. The provider (Kafka/Pdo/...) is app-supplied; the library has none.
 *
 *   $worker = new \Cache\Consumers($container);   // handler map baked in
 *   exit($worker->consume('orders.created', array('maxMessages' => 100)));
 *
 * Long-running by nature, so it is built to be supervised (systemd / k8s): it
 * processes one message at a time (scale by running more processes), bounds its own
 * lifetime (maxMessages / maxSeconds) so a leaky PHP process is recycled, and shuts
 * down gracefully on SIGTERM (finishing the in-flight message first) where pcntl is
 * available.
 *
 * Compatible with PHP 5.3.29.
 */
class Worker
{
    /** @var Container */
    protected $container;

    /** @var array topic => "Class@handle" */
    protected $handlers = array();

    /** @var string container id of the Consumer (provider) bean the app registers */
    protected $consumerId = 'GenAI\\Messaging\\Consumer';

    /** @var bool set by the SIGTERM handler to stop the loop after the current message */
    private $stopping = false;

    public function __construct(Container $container)
    {
        $this->container = $container;
    }

    /**
     * Set the compiled handler map (topic => "Class@handle").
     * Called by Cache\Consumers::__construct().
     *
     * @param array $handlers
     * @return Worker $this
     */
    public function setHandlers(array $handlers)
    {
        $this->handlers = $handlers;

        return $this;
    }

    /**
     * Consume until a limit is hit or a stop is requested.
     *
     * @param string|null $topic   one topic, or null/'' to listen to EVERY registered
     *                             handler at once (fan-in) — `php bin/app consume`.
     * @param array       $options maxMessages (0 = unlimited), maxSeconds (0 = unlimited),
     *                            pollSeconds (idle sleep when nothing is ready, default 1)
     * @return int exit code (0 ok; 1 unknown topic / no handlers)
     */
    public function consume($topic = null, $options = array())
    {
        if (empty($this->handlers)) {
            fwrite(STDERR, "No #[MessageHandler] classes are registered.\n");
            return 1;
        }

        // No topic -> all registered topics; otherwise just the named one (must exist).
        if ($topic === null || $topic === '') {
            $topics = array_keys($this->handlers);
        } else {
            if (!isset($this->handlers[$topic])) {
                fwrite(STDERR, 'No #[MessageHandler] registered for topic "' . $topic . '".' . "\n\n");
                $this->listTopics();
                return 1;
            }
            $topics = array($topic);
        }

        $maxMessages = isset($options['maxMessages']) ? (int) $options['maxMessages'] : 0;
        $maxSeconds  = isset($options['maxSeconds'])  ? (int) $options['maxSeconds']  : 0;
        $pollSeconds = isset($options['pollSeconds']) ? (int) $options['pollSeconds'] : 1;

        $consumer = $this->container->get($this->consumerId);

        $this->installSignals();

        // Trace: ONE process handles MANY messages, so the id is established PER
        // MESSAGE (not once at boot). Between messages the context sits on the worker
        // baseline. Guarded so genai/trace stays an optional dependency.
        $traced = class_exists('GenAI\\Trace\\TraceContext');
        if ($traced) {
            \GenAI\Trace\TraceContext::start();   // worker-process baseline (idle logs)
        }

        $started   = time();
        $processed = 0;

        while (!$this->stopping) {
            $this->dispatchSignals();

            $event = $consumer->receiveAny($topics);
            if ($event === null) {
                if ($maxSeconds > 0 && (time() - $started) >= $maxSeconds) {
                    break;
                }
                sleep($pollSeconds > 0 ? $pollSeconds : 1);
                continue;
            }

            // Route to the handler for the topic this message actually came from.
            $from = $event->getTopic();
            if (!isset($this->handlers[$from])) {
                error_log('No handler for topic "' . $from . '"; dropping.');
                $consumer->nack($event);
                continue;
            }
            list($class, $method) = explode('@', $this->handlers[$from], 2);

            // Bind this message's trace id for the whole handle (incl. ack/nack logs).
            if ($traced) {
                \GenAI\Trace\TraceContext::start($this->messageTraceId($event));
            }
            try {
                $handler = $this->container->get($class);
                call_user_func(array($handler, $method), $event->getBody(), $event);
                $consumer->ack($event);
            } catch (\Exception $e) {
                error_log('Message handling failed on "' . $from . '": ' . $e->getMessage());
                $consumer->nack($event);   // the Consumer impl decides requeue vs dead-letter
            }
            if ($traced) {
                \GenAI\Trace\TraceContext::start();   // back to the worker baseline (no finally on 5.3)
            }

            $processed++;
            if ($maxMessages > 0 && $processed >= $maxMessages) {
                break;
            }
            if ($maxSeconds > 0 && (time() - $started) >= $maxSeconds) {
                break;
            }
        }

        return 0;
    }

    /**
     * The correlation id to bind while handling a message: the inbound 'X-Request-Id'
     * header (set by the producer) so the publishing request and this handler share
     * one trace; otherwise a fresh id so the message's logs are still correlated on
     * their own. Caller guards on genai/trace being present.
     *
     * @param mixed $event the MessageEvent
     * @return string
     */
    private function messageTraceId($event)
    {
        if (method_exists($event, 'getHeader')) {
            $id = $event->getHeader('X-Request-Id');
            if ($id !== null && $id !== '') {
                return $id;
            }
        }
        return \GenAI\Trace\TraceContext::newId();
    }

    /** Topics this worker knows how to consume (for the unknown-topic message). */
    private function listTopics()
    {
        echo "Consumable topics:\n";
        foreach ($this->handlers as $topic => $handler) {
            printf("  %-28s %s\n", $topic, $handler);
        }
    }

    /** Trap SIGTERM/SIGINT so a deploy can stop the worker between messages. */
    private function installSignals()
    {
        if (function_exists('pcntl_signal')) {
            $stop = array($this, 'requestStop');
            pcntl_signal(SIGTERM, $stop);
            pcntl_signal(SIGINT, $stop);
        }
    }

    private function dispatchSignals()
    {
        if (function_exists('pcntl_signal_dispatch')) {
            pcntl_signal_dispatch();
        }
    }

    /** Signal callback: finish the current message, then leave the loop. */
    public function requestStop()
    {
        $this->stopping = true;
    }
}
