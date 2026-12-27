// Run from tests/browser. Use --screenshots to refresh the README evidence.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { resolve } from "node:path";
import { chromium } from "playwright";
import axe from "axe-core";

const baseDir = resolve(import.meta.dirname, "../..");
const svc = randomBytes(24).toString("hex");
const op = randomBytes(24).toString("hex");
const take = process.argv.includes("--screenshots");
const backend = spawn("uv", ["run", "--frozen", "python", "tests/browser/server.py"], {
  cwd: baseDir, stdio: ["pipe", "pipe", "inherit"],
  env: { ...process.env, PYTHONUTF8: "1", TEST_OP: op, TEST_SVC: svc },
});
const done = once(backend, "exit");
let browser;
try {
  const lines = createInterface({ input: backend.stdout });
  const [url] = await Promise.race([once(lines, "line"), done.then(() => { throw Error("Server stopped"); })]);
  assert.match(url, /^http:\/\/127\.0\.0\.1:\d+$/);
  browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH || undefined });
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 }, locale: "zh-CN" });
  const errors = [], violations = [];
  page.on("pageerror", err => errors.push(err.message));
  page.on("request", req => {
    if (req.url().includes(svc) || req.url().includes(op)) errors.push("credential in URL");
  });
  await page.addInitScript(axe.source);
  async function capture(name, check = true) {
    await page.evaluate(() => document.fonts.ready);
    if (check) {
      const issues = await page.evaluate(async () => (await window.axe.run(document, {
        runOnly: { type: "tag", values: ["wcag2a","wcag2aa","wcag21a","wcag21aa"] }
      })).violations.map(v => [v.id, v.nodes.slice(0,3).map(n => n.target)]));
      if (issues.length) violations.push([name,issues]);
    }
    if (take) await page.screenshot({ path: resolve(baseDir, "docs/screenshots", name + ".png"), animations: "disabled" });
    console.log("checked", name);
  }
  const access = async secret => {
    await page.fill("#access-secret", secret);
    await page.click('#access-form [type="submit"]');
    await page.waitForSelector("#access-dialog", { state:"hidden" });
  };
  const scenario = async (n, status) => {
    const created = page.waitForResponse(r => r.url().endsWith("/runs") && r.status() === 201);
    await page.locator(".scenario-btn").nth(n).click();
    await created;
    await page.waitForFunction(expected => document.getElementById("run-state-indicator").textContent.includes(expected), status);
  };
  await page.goto(url);
  await access(svc);
  await page.waitForSelector("#session-btn");
  await page.waitForFunction(() => document.querySelector("#skills-saved-badge").textContent.includes("%"));
  await scenario(0, "已完成");
  assert.match(await page.innerText("#chat-feed"), /48/);
  await capture("01-console-standup");
  await page.click("#tab-trace");
  await page.keyboard.press("ArrowRight");
  await page.waitForSelector("#panel-skills");
  await page.locator("#panel-skills button").first().click();
  await capture("04-skills-disclosure");
  await page.click("#tab-wiki");
  await page.click("#wiki-sync-btn");
  await access(op);
  await page.waitForFunction(() => document.querySelector("#wiki-detail").textContent.includes("已索引"));
  await scenario(1, "已完成");
  await page.locator("#wiki-list button").filter({hasText:"mcp-contract-review"}).first().click();
  await capture("03-wiki-conflict");
  await page.click("#tab-trace");
  await scenario(2, "等待人工审批");
  await page.waitForSelector(".hitl-actions .btn-danger");
  await capture("02-hitl-guardrail");
  await page.click(".hitl-actions .btn-danger");
  await access(op);
  await page.waitForFunction(() => document.querySelector("#run-state-indicator").textContent.includes("已完成"));
  await scenario(3, "等待人工审批");
  await capture("08-injection-warning");
  await page.click(".hitl-actions .btn-danger");
  await access(op);
  await page.waitForFunction(() => document.querySelector("#run-state-indicator").textContent.includes("已完成"));
  await page.click("#open-api-settings-btn");
  await page.click("#cfg-test-btn");
  await access(op);
  await page.waitForSelector(".cfg-feedback-ok");
  await page.click("#cfg-save-btn");
  await access(op);
  await page.waitForFunction(() => document.querySelector("#cfg-feedback").textContent.includes("已切换"));
  await page.getByRole("button", { name:"DeepSeek", exact:true }).click();
  await capture("06-model-settings");
  for (const width of [390,320]) {
    await page.setViewportSize({width, height:844});
    const overflow = await page.evaluate(() => {
      const dialog = document.querySelector("#llm-settings-dialog");
      const cols = getComputedStyle(dialog.querySelector(".form-grid")).gridTemplateColumns;
      return [dialog.scrollWidth - dialog.clientWidth,cols.split(" ").length,document.documentElement.scrollWidth - innerWidth];
    });
    assert.deepEqual(overflow,[0,1,0]);
    if (width === 390) await capture("07-mobile-settings");
  }
  await page.keyboard.press("Escape");
  assert.equal(await page.evaluate(() => document.activeElement.id), "open-api-settings-btn");
  await page.setViewportSize({width:1440,height:900});
  await page.click("#session-btn");
  await page.waitForSelector("#access-dialog");
  assert.deepEqual(errors, []);
  assert.deepEqual(violations, []);
  if (take) {
    await page.goto(url + "/docs");
    await page.waitForSelector(".swagger-ui .opblock");
    await capture("05-swagger-docs", false);
  }
} finally {
  await browser?.close();
  backend.stdin.end("\n");
  await done;
}
