<?php

namespace GenAI\Messaging;

/**
 * The consume side — the seam the Worker drives. An app's chosen provider (Kafka,
 * Pdo, SQS, ...) implements this and registers it as the GenAI\Messaging\Consumer
 * container bean. The library ships NO implementation — each app brings its own.
 *
 * The Worker only knows "receive one (from one queue or any of several), then ack or
 * nack it"; retry/dead-letter policy lives in the implementation (only it persists
 * the attempt count / offsets).
 *
 * Runtime contract (PHP 5.3-safe).
 */
interface Consumer
{
    /**
     * Claim the next available message on $topic, or null if none is ready.
     *
     * @param string $topic
     * @return MessageEvent|null
     */
    public function receive($topic);

    /**
     * Claim the next message from ANY of $topics (MessageEvent::getTopic() says which),
     * or null. Powers `consume` with no topic — one process over every handler.
     *
     * @param array $topics
     * @return MessageEvent|null
     */
    public function receiveAny(array $topics);

    /**
     * Mark a message done (handler succeeded).
     *
     * @param MessageEvent $event
     * @return void
     */
    public function ack(MessageEvent $event);

    /**
     * Handling failed — requeue (with backoff) or dead-letter, per the impl's policy.
     *
     * @param MessageEvent $event
     * @return void
     */
    public function nack(MessageEvent $event);
}
