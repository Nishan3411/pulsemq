"use client";

import { useState } from "react";
import { snippets } from "@/snippets";

const list = snippets(["127.0.0.1:7150"], "http://127.0.0.1:7160", "orders", "billing");
export function Code() {
  const [name, setName] = useState("Python"), s = list.find((x) => x.name === name)!;
  return (
    <div className="code">
      <div className="seg" role="group" aria-label="Language">{list.map((x) => <button key={x.name} type="button" aria-pressed={x.name === name} onClick={() => setName(x.name)}>{x.name}</button>)}</div>
      <p>{s.note}</p>
      <div className="code-two"><div><h3>Publish</h3><pre tabIndex={0} aria-label={`${name}: publish`}>{s.publish}</pre></div><div><h3>Consume</h3><pre tabIndex={0} aria-label={`${name}: consume`}>{s.consume}</pre></div></div>
    </div>
  );
}
