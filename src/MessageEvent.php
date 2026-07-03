<?php

namespace GenAI\Messaging;

/**
 * One message moving through the system: the decoded body a handler receives, plus
 * the metadata a Consumer needs to ack / retry it. Provider-agnostic — a Kafka,
 * Pdo, SQS, ... Consumer all hand back a MessageEvent.
 *
 *   $event->getBody();     // decoded payload (array from JSON, or raw string)
 *   $event->getTopic();    // which topic it came from (routes to the handler)
 *   $event->getAttempts(); // delivery attempt number (>= 1)
 *   $event->getId();       // provider handle (row id, rdkafka Message, ...) — opaque
 *
 * Compatible with PHP 5.3.29.
 */
class MessageEvent
{
    private $id;
    private $topic;
    private $body;
    private $raw;
    private $attempts;
    private $headers;

    /**
     * @param mixed  $id       provider handle used by ack()/nack()
     * @param string $topic    topic this came from
     * @param mixed  $body     decoded payload handed to the handler
     * @param string $raw      original wire payload
     * @param int    $attempts delivery attempt number (>= 1)
     * @param array  $headers  name => value message headers (e.g. 'X-Request-Id')
     */
    public function __construct($id, $topic, $body, $raw, $attempts, $headers = array())
    {
        $this->id       = $id;
        $this->topic    = $topic;
        $this->body     = $body;
        $this->raw      = $raw;
        $this->attempts = (int) $attempts;
        $this->headers  = is_array($headers) ? $headers : array();
    }

    public function getId()       { return $this->id; }
    public function getTopic()    { return $this->topic; }
    public function getBody()     { return $this->body; }
    public function getRaw()      { return $this->raw; }
    public function getAttempts() { return $this->attempts; }
    public function getHeaders()  { return $this->headers; }

    /** One message header by name (e.g. 'X-Request-Id'), or $default if absent. */
    public function getHeader($name, $default = null)
    {
        return isset($this->headers[$name]) ? $this->headers[$name] : $default;
    }
}
