/** Navigation, search and page titles share this list. */
export interface Page { path: string; name: string; what: string }
export const sections: [string, Page[]][] = [
  ['Flow', [
    { path: '/', name: 'Overview', what: 'What moves, what waits, what needs you' },
    { path: '/play', name: 'Playground', what: 'Publish, pause a consumer, watch the queue grow' },
  ]],
  ['Messages', [
    { path: '/topics', name: 'Topics', what: 'Partitions, retention, publishing' },
    { path: '/messages', name: 'Messages', what: 'Read and search what is stored' },
    { path: '/producers', name: 'Producers', what: 'Who publishes, how much, with which guarantee' },
  ]],
  ['Consumers', [
    { path: '/groups', name: 'Groups', what: 'Positions, members, delivery rules' },
    { path: '/queues', name: 'Queues', what: 'Every message a group has in hand' },
    { path: '/lag', name: 'Lag', what: 'Who falls behind, and when it is caught up' },
    { path: '/dlq', name: 'Dead letters', what: 'Messages a group gave up on' },
  ]],
  ['Cluster', [
    { path: '/brokers', name: 'Replication', what: 'Brokers, leaders and copies' },
    { path: '/performance', name: 'Performance', what: 'Throughput and response times' },
    { path: '/config', name: 'Configuration', what: 'Settings of every broker, compared' },
    { path: '/clients', name: 'Client code', what: 'Go, Python, Node.js, Java, HTTP' },
  ]],
];
export const pages = sections.flatMap(([, p]) => p);
