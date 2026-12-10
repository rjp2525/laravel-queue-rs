<?php
// Regenerate encrypter.json with the real illuminate/encryption:
//   composer require illuminate/encryption   (in a scratch dir)
//   php tests/fixtures/encrypter.php /path/to/vendor/autoload.php > tests/fixtures/encrypter.json

require $argv[1];

use Illuminate\Encryption\Encrypter;

class ProcessPodcast
{
    public $podcast = 42;
    protected $queue = 'default';
    private $secret = "naïve \x00 bytes";
}

$command = serialize(new ProcessPodcast);

$fixtures = [];
foreach (['aes-128-cbc', 'aes-256-cbc', 'aes-128-gcm', 'aes-256-gcm'] as $cipher) {
    $key = 'base64:'.base64_encode(Encrypter::generateKey($cipher));
    $encrypter = new Encrypter(base64_decode(substr($key, 7)), $cipher);
    foreach (['', 'hello', 'héllo wörld ✓', str_repeat('x', 100), $command] as $plaintext) {
        foreach ([true, false] as $serialized) {
            $fixtures[] = [
                'cipher' => $cipher,
                'key' => $key,
                'plaintext' => $plaintext,
                'serialized' => $serialized,
                'payload' => $encrypter->encrypt($plaintext, $serialized),
            ];
        }
    }
}

echo json_encode($fixtures, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE), "\n";
