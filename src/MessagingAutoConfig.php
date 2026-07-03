<?php

namespace GenAI\Messaging;

use GenAI\Boot\AutoConfig;

/**
 * The messaging front (implements GenAI\Boot\AutoConfig; genai/messaging requires
 * genai/boot for the contract — the SPI direction, not a cycle).
 *
 * Claims the CLI verb:
 *
 *   app consume [topic] [--max-messages=N] [--max-time=S] [--poll=S]
 *
 * and runs the compiled Worker. With a topic it consumes just that one; with NO
 * topic it consumes every registered handler at once (fan-in). Higher priority()
 * than the console catch-all so `consume` is handled here, not treated as a command.
 *
 * Declared in composer.json: extra.genai.autoconfig.
 *
 * Runtime class (PHP 5.3-safe).
 */
class MessagingAutoConfig implements AutoConfig
{
    public function priority()
    {
        return 10;   // CLI verb: above the console catch-all
    }

    public function required()
    {
        return array('Cache\\Consumers');
    }

    public function supports($context)
    {
        return $context->isCli() && $context->arg(1) === 'consume';
    }

    public function run($container, $system, $context)
    {
        // Args after "consume": the first non-flag is the topic (optional — omit it
        // to consume EVERY registered handler); --flags set the run options.
        $argv    = $context->argv();
        $topic   = null;
        $options = array();
        $n = count($argv);
        for ($i = 2; $i < $n; $i++) {
            $arg = $argv[$i];
            if (preg_match('/^--max-messages=(\d+)$/', $arg, $m)) {
                $options['maxMessages'] = (int) $m[1];
            } elseif (preg_match('/^--max-time=(\d+)$/', $arg, $m)) {
                $options['maxSeconds'] = (int) $m[1];
            } elseif (preg_match('/^--poll=(\d+)$/', $arg, $m)) {
                $options['pollSeconds'] = (int) $m[1];
            } elseif ($topic === null && substr($arg, 0, 2) !== '--') {
                $topic = $arg;
            }
        }

        $worker = new \Cache\Consumers($container);
        $code   = $worker->consume($topic, $options);   // null topic -> all handlers

        exit(is_int($code) ? $code : 0);   // CLI front: terminate with the exit code itself
    }
}
