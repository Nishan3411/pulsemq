/** Working examples for every client. The website and the dashboard show the same text. */
export interface Snippet { name: string; note: string; publish: string; consume: string; install: string }
export function snippets(brokers: string[], http: string, topic: string, group: string): Snippet[] {
  const first = brokers[0] ?? '127.0.0.1:7150', all = brokers.join(',');
  const env = first === '127.0.0.1:7150' ? '' : `PULSEMQ_BROKERS=${all} `; // the program looks there by itself
  return [
    {
      name: 'Python', note: 'Python 3.10 or newer, standard library only.', install: 'pip install ./sdk/python',
      publish: `from pulsemq import Client

with Client("${all}") as client:
    placed = client.producer().send("${topic}", "hello", key="customer-9")
    print(placed.partition, placed.offset)`,
      consume: `from pulsemq import Client

with Client("${all}") as client:
    with client.consumer("${group}", "${topic}", max_attempts=5) as consumer:
        for m in consumer.poll(max_messages=10):
            print(m.partition, m.offset, m.key, m.value)
            consumer.ack(m)`,
    },
    {
      name: 'Node.js', note: 'No dependencies, with types.', install: 'npm install ./sdk/node',
      publish: `import { Client } from 'pulsemq';

const client = new Client({ brokers: '${all}' });
const placed = await client.producer().send('${topic}', { key: 'customer-9', value: 'hello' });
console.log(placed.partition, placed.offset);
client.close();`,
      consume: `import { Client } from 'pulsemq';

const client = new Client({ brokers: '${all}' });
const consumer = await client.consumer({ group: '${group}', topics: '${topic}', maxAttempts: 5 });
await consumer.run(async (m) => {
  await handle(m.value.toString()); // returning acknowledges, throwing retries
});`,
    },
    {
      name: 'Go', note: 'Standard library only.', install: 'go get github.com/Nishan3411/pulsemq/client',
      publish: `c, err := client.New(client.Config{Brokers: []string{${brokers.map((b) => `"${b}"`).join(', ')}}})
if err != nil {
    return err
}
defer c.Close()
p := c.NewProducer(client.ProducerConfig{})
defer p.Close()
placed, err := p.SendSync(ctx, "${topic}", client.Record{Key: []byte("customer-9"), Value: []byte("hello")})`,
      consume: `consumer, err := c.NewConsumer(ctx, client.ConsumerConfig{
    Group: "${group}", Topics: []string{"${topic}"}, MaxAttempts: 5,
})
if err != nil {
    return err
}
defer consumer.Close()
err = consumer.Run(ctx, func(ctx context.Context, m *client.Message) error {
    return handle(m.Value) // client.Permanent(err) skips the remaining attempts
})`,
    },
    {
      name: 'Java', note: 'Java 21, no dependencies.', install: 'sdk/java/build.sh   # makes the jar',
      publish: `try (Client client = new Client("${first}")) {
    var placed = client.producer().send("${topic}", NewRecord.of("customer-9", "hello"));
    System.out.println(placed);
}`,
      consume: `try (Client client = new Client("${first}");
     Consumer consumer = client.consumer(new Consumer.Options("${group}", "${topic}").maxAttempts(5))) {
    consumer.run(message -> handle(message.text())); // returning acknowledges, throwing retries
}`,
    },
    {
      name: 'HTTP', note: 'For scripts and languages without a client. A consumer has to send heartbeats itself.', install: 'curl, or anything that speaks HTTP',
      publish: `curl -X POST ${http}/api/topics/${topic}/messages \\
  -H 'Content-Type: application/json' \\
  -d '{"messages":[{"key":"customer-9","value":"hello"}]}'`,
      consume: `# 1. Join. The answer contains "member".
curl -X POST ${http}/api/groups/${group}/members \\
  -H 'Content-Type: application/json' -d '{"topics":["${topic}"]}'

# 2. Fetch work. Each delivery has a "tag".
curl -X POST ${http}/api/groups/${group}/members/MEMBER/poll \\
  -H 'Content-Type: application/json' -d '{"max":10,"waitMs":5000}'

# 3. Acknowledge.
curl -X POST ${http}/api/groups/${group}/members/MEMBER/settle \\
  -H 'Content-Type: application/json' \\
  -d '{"items":[{"topic":"${topic}","partition":0,"offset":1,"tag":"TAG","action":"ack"}]}'`,
    },
    {
      name: 'Command line', note: 'The same program that runs the broker.', install: 'go build -o bin/pulsemq ./cmd/pulsemq',
      publish: `${env}pulsemq produce ${topic} -m 'hello' -key customer-9`,
      consume: `${env}pulsemq consume ${topic} -group ${group}`,
    },
  ];
}

/** What a caller can rely on, and what not. */
export const guarantees: [string, string][] = [
  ['Published with quorum', 'The message is on a majority of its replicas. It survives the loss of any minority of brokers.'],
  ['Published with leader', 'The leader has it. If that broker fails before the others copied it, the message is gone although it was reported as stored.'],
  ['Delivered at least once', 'A consumer that crashes, or is slower than the time to acknowledge, causes a repeat. Handlers must tolerate that, for example by remembering what they have done.'],
  ['Order within a partition', 'For one producer, with ordered delivery. Messages with the same key share a partition.'],
  ['Repeated sends', 'A client that retries after a lost answer does not store the message twice, within limits that ARCHITECTURE.md describes. HTTP requests have no such protection.'],
  ['Exactly once', 'Not provided.'],
];
