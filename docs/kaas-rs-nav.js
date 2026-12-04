// The kaas-rs bar, for an mdBook book.
//
// kaas.rs, the kaas-broker book and the kaas-lib book are three Pages sites
// from three repos. This is what makes them read as one: every one of them
// carries the same home link and the same links across, in the same order.
// kaas.rs has its own copy in its <nav class="siteNav">; this file is the
// books' half.
//
// The canonical copy is mdbook/kaas-rs-nav.js in kaas-rs/kaas-landing-page.
// Each book carries a byte-for-byte copy as docs/kaas-rs-nav.js, loaded
// through book.toml's additional-js (with docs/kaas-rs-nav.css beside it).
// Edit the canonical copy, then copy it into both books.
//
// It adds two things to the page mdBook built:
//  * a block pinned to the top of the sidebar: the kaas logo and wordmark
//    linking home, then the links across, with this book's own one marked;
//  * the logo in the menu bar's right-hand buttons, linking home, because the
//    sidebar starts closed on a phone.
// Without JavaScript neither appears, and the book works exactly as before.
(() => {
  "use strict";

  const HOME = "https://kaas.rs/";
  // Same order and labels as the bar on kaas.rs. `repo` marks a book, so the
  // book you are reading can mark its own link.
  const LINKS = [
    { repo: "kaas-broker", label: "Broker docs", href: "https://kaas-rs.github.io/kaas-broker/" },
    { repo: "kaas-lib", label: "kaas-lib docs", href: "https://kaas-rs.github.io/kaas-lib/" },
    { label: "Projects", href: "https://kaas.rs/#projects" },
    // GitHub has no way back, so it opens in a new tab; the rest stay in this one.
    { label: "GitHub", href: "https://github.com/kaas-rs", newTab: true },
  ];

  // Which book is this? Each book already names its repository in book.toml
  // (git-repository-url), and mdBook renders that as the menu bar's GitHub
  // button. Using it keeps the two copies of this file identical, and it is
  // right under `mdbook serve` too, where the URL says nothing.
  const repoButton = document.getElementById("git-repository-button");
  const repoHref = repoButton && repoButton.closest("a") ? repoButton.closest("a").href : "";
  const here = repoHref.replace(/\/+$/, "").split("/").pop();

  // docs/theme/favicon.svg replaces mdBook's favicon with the kaas logo, so the
  // book already ships it at its root.
  const root = typeof path_to_root === "string" ? path_to_root : "";
  const LOGO = root + "favicon.svg";

  function el(tag, attrs, children) {
    const node = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) node.setAttribute(k, v);
    for (const c of children || []) node.append(c);
    return node;
  }
  // alt="" and aria-hidden: the logo always sits beside a name or a label.
  const logo = (size) => el("img", { src: LOGO, alt: "", "aria-hidden": "true", width: size, height: size });

  // ---- the sidebar block ----
  const sidebar = document.getElementById("sidebar");
  const scrollbox = sidebar && sidebar.querySelector(".sidebar-scrollbox");
  if (sidebar && scrollbox) {
    const links = el("div", { class: "kaasrs__links" }, LINKS.map((l) => {
      const attrs = { href: l.href };
      if (l.newTab) { attrs.target = "_blank"; attrs.rel = "noopener"; }
      if (l.repo && l.repo === here) attrs["aria-current"] = "true";
      return el("a", attrs, [l.label]);
    }));
    const block = el("nav", { class: "kaasrs", "aria-label": "kaas-rs sites" }, [
      el("a", { class: "kaasrs__home", href: HOME }, [logo(28), el("span", {}, ["KAAS"])]),
      links,
    ]);
    // A sibling of the scrollbox, not inside it: mdBook restores the TOC's
    // scroll position before this script runs, and content added above the
    // TOC afterwards would shift it. Instead the scrollbox starts below the
    // block, and the block stays put while the TOC scrolls.
    sidebar.insertBefore(block, scrollbox);
    const fit = () => sidebar.style.setProperty("--kaasrs-height", block.offsetHeight + "px");
    fit();
    // The links wrap when the reader drags the sidebar narrower.
    if ("ResizeObserver" in window) new ResizeObserver(fit).observe(block);
  }

  // ---- the menu bar button ----
  const right = document.querySelector("#menu-bar .right-buttons");
  if (right) {
    right.prepend(el("a", { class: "kaasrs-menu-home", href: HOME, title: "kaas.rs", "aria-label": "kaas.rs home" }, [logo(22)]));
  }
})();
