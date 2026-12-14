<?php

declare(strict_types=1);

namespace CrazyGoat\RabbitStream\Tests\Response;

use CrazyGoat\RabbitStream\Buffer\ReadBuffer;
use CrazyGoat\RabbitStream\Exception\DeserializationException;
use CrazyGoat\RabbitStream\Response\ResolveOffsetSpecResponseV1;
use PHPUnit\Framework\TestCase;

class ResolveOffsetSpecResponseV1Test extends TestCase
{
    public function testDeserializesCorrectly(): void
    {
        $raw = pack('n', 0x801f)    // key
            . pack('n', 1)          // version
            . pack('N', 7)          // correlationId
            . pack('n', 0x0001)     // responseCode OK
            . pack('n', 0x0004)     // offsetType (OFFSET = 4)
            . pack('J', 123456);    // offset (uint64 big-endian)

        $response = ResolveOffsetSpecResponseV1::fromStreamBuffer(new ReadBuffer($raw));

        $this->assertInstanceOf(ResolveOffsetSpecResponseV1::class, $response);
        $this->assertSame(7, $response->getCorrelationId());
        $this->assertSame(123456, $response->getOffset());
    }

    /** @return iterable<string, array{int}> */
    public static function nonOffsetTypes(): iterable
    {
        yield 'first' => [1];
        yield 'last' => [2];
        yield 'next' => [3];
        yield 'timestamp' => [5];
        yield 'unknown' => [0xffff];
    }

    #[\PHPUnit\Framework\Attributes\DataProvider('nonOffsetTypes')]
    public function testRejectsAnOffsetTypeOtherThanOffset(int $offsetType): void
    {
        $raw = pack('n', 0x801f)
            . pack('n', 1)
            . pack('N', 7)
            . pack('n', 0x0001)
            . pack('n', $offsetType)
            . pack('J', 1797252830236); // a timestamp must not come back as an offset

        $this->expectException(DeserializationException::class);
        $this->expectExceptionMessage("OffsetType {$offsetType}; only 4 (offset)");
        ResolveOffsetSpecResponseV1::fromStreamBuffer(new ReadBuffer($raw));
    }

    public function testFromArrayAcceptsAnOffsetTypeOfFourOrNone(): void
    {
        $withoutType = ResolveOffsetSpecResponseV1::fromArray(['correlationId' => 1, 'offset' => 500]);
        $withType = ResolveOffsetSpecResponseV1::fromArray(['correlationId' => 1, 'offsetType' => 4, 'offset' => 500]);

        $this->assertSame(500, $withoutType->getOffset());
        $this->assertSame(500, $withType->getOffset());
    }

    public function testFromArrayRejectsAnOffsetTypeOtherThanOffset(): void
    {
        $this->expectException(DeserializationException::class);
        $this->expectExceptionMessage('OffsetType 5; only 4 (offset)');
        ResolveOffsetSpecResponseV1::fromArray(['correlationId' => 1, 'offsetType' => 5, 'offset' => 1797252830236]);
    }

    public function testThrowsOnErrorResponseCode(): void
    {
        $raw = pack('n', 0x801f)
            . pack('n', 1)
            . pack('N', 1)
            . pack('n', 0x0002); // Stream does not exist

        $this->expectException(\Exception::class);
        ResolveOffsetSpecResponseV1::fromStreamBuffer(new ReadBuffer($raw));
    }
}
