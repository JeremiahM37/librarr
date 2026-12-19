// Keeps the UI translatable. Fails when a visible string bypasses t() or a
// catalog key is never used, and lists the keys Russian is missing. French is
// checked by the compiler: fr.ts must have every key.
import { readFileSync, readdirSync } from "node:fs";
import ts from "typescript";

const src = new URL("../src/", import.meta.url);
// Names and abbreviations that read the same in every language.
const names =
  /\b(Librarr|SSO|2FA|qBittorrent|Transmission|rTorrent)\b/g;
const visibleAttributes = new Set([
  "alt",
  "aria-label",
  "label",
  "placeholder",
  "title",
]);
const messageCalls = new Set(["confirm", "setError", "setNotice", "Error"]);

const problems = [];
const literals = new Set();
const prefixes = [];

function parse(path) {
  const text = readFileSync(new URL(path, src), "utf8");
  return ts.createSourceFile(path, text, ts.ScriptTarget.Latest, true);
}
function report(node, text) {
  if (!/\p{L}{2}/u.test(text.replace(names, ""))) return;
  const file = node.getSourceFile();
  const line = file.getLineAndCharacterOfPosition(node.getStart()).line;
  const lines = file.text.split("\n");
  if (/i18n-ignore/.test(`${lines[line - 1]}${lines[line]}`)) return;
  problems.push(
    `${file.fileName}:${line + 1}  ${text.trim().replace(/\s+/g, " ")}`,
  );
}
// Follows an expression down to the text it can show. Other calls, t()
// included, and nested elements are left alone.
function checkText(node) {
  if (!node) return;
  if (ts.isStringLiteralLike(node)) report(node, node.text);
  else if (ts.isTemplateExpression(node)) {
    report(
      node,
      [node.head, ...node.templateSpans.map((s) => s.literal)]
        .map((part) => part.text)
        .join(" "),
    );
    for (const span of node.templateSpans) checkText(span.expression);
  } else if (ts.isConditionalExpression(node)) {
    checkText(node.whenTrue);
    checkText(node.whenFalse);
  } else if (ts.isBinaryExpression(node)) {
    const operator = node.operatorToken.kind;
    const shown = [
      ts.SyntaxKind.BarBarToken,
      ts.SyntaxKind.QuestionQuestionToken,
      ts.SyntaxKind.PlusToken,
    ];
    if (shown.includes(operator)) checkText(node.left);
    if (
      shown.includes(operator) ||
      operator === ts.SyntaxKind.AmpersandAmpersandToken
    )
      checkText(node.right);
  } else if (ts.isParenthesizedExpression(node)) checkText(node.expression);
}
function visit(node) {
  if (ts.isStringLiteralLike(node)) literals.add(node.text);
  if (ts.isTemplateExpression(node) && node.head.text)
    prefixes.push(node.head.text);
  if (ts.isJsxText(node)) report(node, node.text);
  else if (ts.isJsxExpression(node) && !ts.isJsxAttribute(node.parent))
    checkText(node.expression);
  else if (
    ts.isJsxAttribute(node) &&
    visibleAttributes.has(node.name.getText())
  )
    checkText(
      node.initializer && ts.isJsxExpression(node.initializer)
        ? node.initializer.expression
        : node.initializer,
    );
  else if (ts.isCallExpression(node) || ts.isNewExpression(node)) {
    const name = ts.isPropertyAccessExpression(node.expression)
      ? node.expression.name.text
      : node.expression.getText();
    if (messageCalls.has(name)) checkText(node.arguments?.[0]);
  }
  ts.forEachChild(node, visit);
}
function catalogKeys(language) {
  const keys = [];
  for (const statement of parse(`i18n/${language}.ts`).statements) {
    if (!ts.isVariableStatement(statement)) continue;
    let value = statement.declarationList.declarations[0].initializer;
    if (ts.isSatisfiesExpression(value)) value = value.expression;
    for (const property of value.properties) keys.push(property.name.text);
  }
  return keys;
}

for (const file of readdirSync(src))
  if (/\.tsx?$/.test(file)) visit(parse(file));

const english = catalogKeys("en");
const russian = new Set(catalogKeys("ru"));
const unused = english.filter(
  (key) => !literals.has(key) && !prefixes.some((p) => key.startsWith(p)),
);
const missing = english.filter((key) => !russian.has(key));
if (missing.length)
  console.warn(
    `i18n: ${missing.length} of ${english.length} keys have no Russian yet: ${missing.join(", ")}`,
  );
if (problems.length)
  console.error(
    `i18n: text that bypasses t() (mark a deliberate one with // i18n-ignore):\n  ${problems.join("\n  ")}`,
  );
if (unused.length)
  console.error(`i18n: keys nothing uses:\n  ${unused.join("\n  ")}`);
if (problems.length || unused.length) process.exit(1);
