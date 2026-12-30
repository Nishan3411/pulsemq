# Design

Two interfaces share one identity: the public site in `site/` and the dashboard in `web/`, which is built into the
broker. This page records whom they are for and the decisions behind them.

## Who it is for

- **On call.** Something is late. Which group is behind, since when, and is it catching up?
- **Developer of a consumer.** Why does my message come again, who has it now, and what happens after the last attempt?
- **Operator.** Is every copy in sync, and may I restart this broker?
- **Visitor of the site.** Should understand within a minute what a log with retries is, and see that failures were measured.

## The idea

*Lag is a distance.* A partition is a belt. New messages enter at one end and everything moves on. A consumer group is a
place on the belt, and how far it is behind is a length you can see, not only a number.

**Lime is a message that somebody still has to handle, and nothing else.** No button, link or headline is lime. A calm system
is therefore almost colourless, and a growing lime stretch is the first thing one notices. Amber is a retry, red is a
message that was given up. Everything else is ink on black. Each state also has a word or a shape.

The logo is a P drawn as a track, with one lime capsule on it.

## Tokens

Defined in `web/src/styles/tokens.css`. The site imports that file.

| Role | Dark | Light |
|---|---|---|
| Page, surface | `#090A09` `#121412` | `#F1F3ED` `#FAFBF8` |
| Text, second text | `#F4F6F1` `#A0A89D` | `#121412` `#545B50` |
| Message waiting: shape, text | `#C1FA42` | `#6F9E00` `#4B6D00` |
| Message done, kept | `#3B4037` | `#C3C9BB` |
| Retry | `#FFB547` | `#965900` |
| Given up | `#FF7468` | `#C03326` |

- **Type:** Space Grotesk for text, Geist Mono for names, keys, offsets and code. Digits have equal widths.
- **Shape:** rules and rows instead of cards, corners of 4 px, 44 px targets on touch screens.
- **Motion:** 140 ms for controls, 220 ms for the interface, 320 ms for panels. Belts move exactly as fast as messages
  arrive. With reduced motion everything stands still and stays readable.

## Site

| Page | Content |
|---|---|
| `/` | One message on its way through the cluster in eight steps, a simulator, recorded failures, guarantees, clients, limits |
| `/measurements` | Throughput, latency and crash tests, with their conditions |
| `/docs` | Start, first message, dashboard, writing a consumer, settings |

![The site](images/site.png)

**The scene is a simulation and says so.** Three belts, one per partition, pass a broker and four groups of readers. The camera
follows one key, `customer-9`, marked by a white ring. `site/scene/flow.ts` holds the rules without any drawing, so they can be
tested. In the last chapter the visitor takes over the controls.

**The failures are real.** "Pull the plug" shows what publishers noticed when a broker was killed, frozen or stopped.
`site/scripts/data.py` records it from real processes, three times each, and keeps the middle run.

The scene loads after the text, pauses when hidden, and lowers its resolution if frames take too long. Without WebGL a still image
takes its place, and the simulator still works. There are no model files.

## Dashboard

| Group | Pages |
|---|---|
| Flow | Overview, Playground |
| Messages | Topics, Messages, Producers |
| Consumers | Groups, Queues, Lag, Dead letters |
| Cluster | Replication, Performance, Configuration, Client code |

`Cmd K` opens a search over pages, topics, groups, dead letters and commands. Filters and open messages are part of the address, so a link shows
the same thing to a colleague.

**The belt has a logarithmic scale.** One message behind and a million behind fit on the same line. Small ticks show single
partitions, because an average hides the one that is stuck.

![The overview](images/overview.png)

**The playground is not a simulation.** The page publishes to a real topic and joins a real group over the HTTP API. One can pause a
consumer, crash it, or send a message that always fails, and see the result on every other page. It removes what it made.

![The playground with a paused consumer](images/playground.png)

**A message knows its readers.** An open message lists, for each group, whether it is done, in hand, failing or still to come.
The queue page shows every message a group has in hand, with the time that is left and the reason of the last failure.

**Catching up has a time.** The lag page compares how fast messages arrive and how fast a group works, and says when it will be done, or
that it never will at this rate.

![Lag of four groups](images/lag.png)

**Hold the picture.** "Live" stops all numbers, so that one can read or compare them.

**Dangerous actions.** Deleting a topic asks for its name. Moving a position can be undone, because the old one is known.
Discarding a dead letter cannot, and the dialog says so.

**First visit.** An empty cluster offers the playground, which fills and empties a queue within a minute, or a first topic.

## Narrow screens

Below 960 px the navigation moves into a drawer. Tables drop the columns that the detail repeats. Belts keep their full
width and put their label above. On the site, the text moves below the scene, and the scene drops its shadows.

## Checks

`npm run check` in `web/` needs a running cluster with the shop example. It opens 22 views at 11 sizes, applies the WCAG 2.2 AA rules of
axe in both themes and carries out 14 tasks. `npm run check` in `site/` does the same for its three pages. Neither replaces a test with a
screen reader, which has not been done. Only Chromium was used.
