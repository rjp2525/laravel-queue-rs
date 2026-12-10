<?php
// Laravel's own RedisQueue, for tests/laravel_interop.rs:
//   php interop.php <vendor/autoload.php> <prefix> push|<jobs to pop>
// Needs illuminate/queue, illuminate/redis and predis/predis.

namespace {
    require $argv[1];
}

namespace App\Jobs {
    class Ping implements \Illuminate\Contracts\Queue\ShouldQueue
    {
        use \Illuminate\Bus\Queueable;

        public $tries = 3;
        public $backoff = [1, 5];

        public function __construct(public int $n) {}
    }

    class SecretPing extends Ping implements \Illuminate\Contracts\Queue\ShouldBeEncrypted {}
}

namespace {
    use Illuminate\Container\Container;
    use Illuminate\Encryption\Encrypter;
    use Illuminate\Queue\RedisQueue;
    use Illuminate\Redis\RedisManager;

    $container = new Container;
    $encrypter = new Encrypter(base64_decode('AckfSECXIvnK5r28GVIWUAxmbBSjTsmF6vU9QNM8Pkc='), 'aes-256-cbc');
    $container->instance(\Illuminate\Contracts\Encryption\Encrypter::class, $encrypter);
    $redis = new RedisManager($container, 'predis', [
        'options' => ['prefix' => $argv[2]],
        'default' => ['host' => '127.0.0.1', 'port' => 6391, 'database' => 3],
    ]);
    $queue = new RedisQueue($redis, 'default', 'default', 90);
    $queue->setContainer($container);
    $queue->setConnectionName('redis');

    if ($argv[3] === 'push') {
        $queue->push(new App\Jobs\Ping(5));
        $queue->push(new App\Jobs\SecretPing(6));
        exit;
    }

    for ($i = 0; $i < (int) $argv[3]; $i++) {
        $job = $queue->pop();
        $command = $job->payload()['data']['command'];
        $command = str_starts_with($command, 'O:') ? unserialize($command) : unserialize($encrypter->decrypt($command));
        echo json_encode([
            'class' => get_class($command),
            'n' => $command->n,
            'attempts' => $job->attempts(),
            'maxTries' => $job->maxTries(),
            'backoff' => $job->backoff(),
            'tags' => $job->payload()['tags'] ?? null,
        ]), "\n";
        $job->release(0);
    }
}
