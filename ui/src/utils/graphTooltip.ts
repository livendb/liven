import { createElement, type ReactHTMLElement } from "react";

/**
 * Render untrusted graph tooltip content through React so database values are
 * inserted as text nodes instead of HTML.
 */
export function tooltipElement(value: unknown): ReactHTMLElement<HTMLElement> {
  return createElement(
    "span",
    null,
    value == null ? "" : String(value),
  ) as ReactHTMLElement<HTMLElement>;
}

export function nodeTooltipLabel(
  node: Record<string, unknown>,
): ReactHTMLElement<HTMLElement> {
  return tooltipElement(node.name);
}

export function linkTooltipLabel(
  link: Record<string, unknown>,
): ReactHTMLElement<HTMLElement> {
  return tooltipElement(link.label);
}
