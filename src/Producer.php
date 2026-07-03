<?php

namespace GenAI\Messaging;

/**
 * The publish side. An app's chosen provider (Kafka, Pdo, SQS, ...) implements this
 * and registers it as the GenAI\Messaging\Producer container bean; app code (or a
 * controller/command) injects Producer and calls send(). The library ships NO
 * implementation — each app brings its own.
 *
 * Runtime contract (PHP 5.3-safe).
 */
interface Producer
{
    /**
     * Publish a payload to a topic, with optional string message headers (carried
     * alongside the body — e.g. 'X-Request-Id' for trace propagation, so the
     * consumer can continue the publishing request's trace).
     *
     * @param string $topic
     * @param mixed  $body    JSON-encodable payload (or a raw string)
     * @param array  $headers name => value string headers (optional)
     * @return void
     */
    public function send($topic, $body, $headers = array());
}
