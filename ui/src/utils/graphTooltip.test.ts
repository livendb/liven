import test from "node:test";
import assert from "node:assert/strict";
import { renderToStaticMarkup } from "react-dom/server";
import {
  linkTooltipLabel,
  nodeTooltipLabel,
  tooltipElement,
} from "./graphTooltip.ts";

test("node labels keep record keys as text, including HTML and script-like content", () => {
  const key = `<img src=x onerror="alert('xss')"> & <script>alert(1)</script>`;
  const rendered = renderToStaticMarkup(nodeTooltipLabel({ name: key }));

  assert.equal(
    rendered,
    "<span>&lt;img src=x onerror=&quot;alert(&#x27;xss&#x27;)&quot;&gt; &amp; &lt;script&gt;alert(1)&lt;/script&gt;</span>",
  );
  assert.ok(!rendered.includes("<img"));
  assert.ok(!rendered.includes("<script"));
  assert.equal(tooltipElement(key).props.children, key);
});

test("link labels keep untrusted field names and correlation values as text", () => {
  const fieldName = `<b onmouseover="alert(1)">orders</b>`;
  const device = `correlated (<svg/onload=alert(1)>)`;
  const fieldRendered = renderToStaticMarkup(linkTooltipLabel({ label: fieldName }));
  const correlatedRendered = renderToStaticMarkup(
    linkTooltipLabel({ label: device }),
  );

  assert.equal(
    fieldRendered,
    "<span>&lt;b onmouseover=&quot;alert(1)&quot;&gt;orders&lt;/b&gt;</span>",
  );
  assert.equal(
    correlatedRendered,
    "<span>correlated (&lt;svg/onload=alert(1)&gt;)</span>",
  );
  assert.ok(!fieldRendered.includes("<b "));
  assert.ok(!correlatedRendered.includes("<svg"));
});

test("normal node and link labels remain plain tooltip text", () => {
  assert.equal(
    renderToStaticMarkup(nodeTooltipLabel({ name: "order-1" })),
    "<span>order-1</span>",
  );
  assert.equal(
    renderToStaticMarkup(linkTooltipLabel({ label: "references users" })),
    "<span>references users</span>",
  );
});

test("special characters, Unicode and empty values stay intact", () => {
  const label = `订单 <>&"' 🚀 café`;
  assert.equal(
    renderToStaticMarkup(linkTooltipLabel({ label })),
    `<span>订单 &lt;&gt;&amp;&quot;&#x27; 🚀 café</span>`,
  );
  assert.equal(nodeTooltipLabel({ name: label }).props.children, label);
  assert.equal(renderToStaticMarkup(tooltipElement(undefined)), "<span></span>");
  assert.equal(renderToStaticMarkup(tooltipElement(null)), "<span></span>");
});
