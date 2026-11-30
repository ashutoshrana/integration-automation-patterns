const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

const html = fs.readFileSync(path.join(__dirname, "index.html"), "utf8");
const [, script] = html.match(/<script>([\s\S]*?)<\/script>/);

test("the page shows the policy decision and actual simulated effect on each run", () => {
  let submit;
  let scenario;
  const elements = {
    demo: { addEventListener(type, fn) { assert.equal(type, "submit"); submit = fn; } },
    result: { dataset: {} },
    writes: {},
    trace: { replaceChildren(...items) { this.steps = items.map((item) => item.textContent); } },
  };
  vm.runInNewContext(script, {
    document: {
      getElementById(id) { return elements[id]; },
      createElement() { return {}; },
    },
    FormData: class { get(name) { assert.equal(name, "scenario"); return scenario; } },
  });

  for (const [input, decision, count] of [
    ["unchanged", "allowed", "1"],
    ["withdrawn", "blocked", "0"],
    ["unchanged", "allowed", "1"],
  ]) {
    scenario = input;
    let prevented = false;
    submit({ currentTarget: elements.demo, preventDefault() { prevented = true; } });
    assert.equal(prevented, true);
    assert.equal(elements.result.dataset.outcome, decision);
    assert.equal(elements.writes.textContent, count);
    assert.equal(elements.trace.steps.length, 6);
    assert.match(elements.trace.steps[3], /checks policy/);
    assert.match(elements.trace.steps[4], /Audit decision/);
    assert.match(elements.trace.steps[5], count === "1" ? /One synthetic/ : /No synthetic/);
  }
});
