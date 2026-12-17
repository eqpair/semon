/* nav.js — semon 공통 상단 메뉴 (모든 페이지에서 공유)
 * 사용법: 헤더 안에 <div id="eq-nav"></div> 다음 줄에 <script src="./nav.js"></script>
 * 메뉴 항목/순서 변경은 아래 ITEMS 한 곳만 수정하면 전 페이지에 반영됨.
 */
(function () {
  var ITEMS = [
    { href: "eqai.html",      label: "EQAI" },
    { href: "reflex.html",    label: "Reflex",   also: ["reflex_btc.html"] },
    { href: "picks.html",     label: "Picks" },
    { href: "index.html",     label: "RRG" },
    { href: "rrg_us.html",    label: "RRG US" },
    { href: "cross.html",     label: "Cross" },
    { href: "momentum.html",  label: "Momentum" },
    { href: "heatmap.html",   label: "Heatmap" },
    { href: "cal.html",       label: "Calendar" }
  ];

  var cur = (location.pathname.split("/").pop() || "index.html").toLowerCase();

  if (!document.getElementById("eq-nav-css")) {
    var st = document.createElement("style");
    st.id = "eq-nav-css";
    st.textContent =
      "#eq-nav{display:flex;align-items:center;gap:6px;flex-wrap:wrap}" +
      "#eq-nav a{white-space:nowrap;font-size:12px;font-weight:500;line-height:1.25;padding:4px 12px;border-radius:4px;" +
      "background:#f3f4f6;color:#374151;text-decoration:none;transition:background .15s,color .15s}" +
      "#eq-nav a:hover{background:#e5e7eb}" +
      "#eq-nav a.on{background:#1f2937;color:#fff}";
    document.head.appendChild(st);
  }

  var box = document.getElementById("eq-nav");
  if (!box) return;
  box.innerHTML = ITEMS.map(function (n) {
    var on = cur === n.href || (n.also && n.also.indexOf(cur) >= 0);
    return '<a href="./' + n.href + '"' + (on ? ' class="on" aria-current="page"' : "") + ">" + n.label + "</a>";
  }).join("");
})();
