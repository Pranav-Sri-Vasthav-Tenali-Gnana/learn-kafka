// How-to guides shown on the Cheatsheets page (#/cheatsheets/guide-*).
export const GUIDES = {
  'guide-board': ['How to use the Design Board', `
    <p>The Design Board is an infinite canvas for system design diagrams that also <b>understands</b> them: it can push traffic through your design, show the load on every component, review it for common mistakes, and check it against a challenge brief. Everything is saved in this browser; export whenever you want a file.</p>
    <h3>Build a diagram</h3>
    <ol><li><b>Add components</b>: drag from the left panel, click an item to drop it in the middle, or <b>double-click</b> empty space and type (“cache”, “queue”, “db”).</li>
      <li><b>Connect</b>: hover a component, then drag from one of its four dots onto another component. Drop on empty space to create a new component already connected.</li>
      <li><b>Rename</b>: double-click a component or a connection label. <kbd>Enter</kbd> on a selected component also edits it.</li>
      <li><b>Group</b>: select several components and press <i>Group in a zone</i> (a region, VPC or data centre). Dragging a zone moves everything inside it.</li>
      <li><b>Annotate</b>: sticky notes for requirements and estimates, text for titles. The Inspect tab (nothing selected) has a notes field saved with the board.</li></ol>
    <h3>Move around</h3>
    <ul><li>Mouse wheel zooms at the pointer; a trackpad scrolls; pinch zooms. <kbd>F</kbd> fits the design (or the selection) to the screen.</li>
      <li>Pan with <kbd>Space</kbd>+drag, the middle or right mouse button, or the ✋ tool (<kbd>H</kbd>; <kbd>V</kbd> returns to select).</li>
      <li>Drag on empty space to select with a box; <kbd>Shift</kbd>+click adds to the selection. The minimap (bottom right) jumps anywhere.</li></ul>
    <h3>Make it quantitative</h3>
    <ol><li>Select the Users (or another client) node and set its <b>traffic</b> in requests per second.</li>
      <li>On each component set <b>replicas</b> and, if you like, <b>capacity per instance</b> (sensible defaults are provided: a service handles ~1,000 req/s, a SQL primary ~5,000, an LLM replica ~20).</li>
      <li>Caches and CDNs have a <b>hit ratio</b>: only misses continue downstream. Load balancers split evenly across their targets. Every other component forwards 100% to each outgoing request link, unless you set a <b>share %</b> on the link (for example 10% for writes).</li>
      <li>Mark links as <b>Request</b>, <b>Message</b> (async, dashed) or <b>Data / replication</b> (dotted; carries no request traffic).</li>
      <li>Press <b>▶ Simulate traffic</b>. Each component shows req/s and utilisation; links show their flow. Green under 75%, amber up to 100%, red when overloaded.</li></ol>
    <h3>Review and challenges</h3>
    <ul><li><b>Review</b> scores the design and lists problems: overloaded components, single points of failure, clients talking to databases, queues nobody consumes, read-heavy databases without a cache, missing monitoring. Hover a finding to highlight it; click it to select and zoom.</li>
      <li><b>Challenges</b> give you a brief (URL shortener, news feed, chat, rate limiter, notifications, RAG…). Requirements tick themselves as your design meets them. When you are done, open the reference design and compare.</li></ul>
    <h3>Save, export, share</h3>
    <ul><li>Boards auto-save in this browser. The board menu (top left) switches, renames, duplicates and deletes boards.</li>
      <li><b>Export</b>: PNG (2× or 4×) for documents and slides, SVG for a vector you can edit in Figma or Inkscape, JSON to back up or move a board to another computer (use <b>Import</b>), and Mermaid text to paste into GitHub, Notion or Markdown docs.</li>
      <li>Every lesson has <b>⧉ Open on board</b>: it copies that lesson’s diagram, at the current step, into a new board you can extend.</li></ul>
    <h3>Shortcuts</h3>
    <p><kbd>Ctrl</kbd>+<kbd>Z</kbd> undo · <kbd>Ctrl</kbd>+<kbd>Y</kbd> redo · <kbd>Ctrl</kbd>+<kbd>C</kbd>/<kbd>V</kbd> copy/paste · <kbd>Ctrl</kbd>+<kbd>D</kbd> duplicate · <kbd>Ctrl</kbd>+<kbd>A</kbd> select all · <kbd>Del</kbd> delete · arrows nudge (<kbd>Shift</kbd> for bigger steps) · <kbd>Esc</kbd> deselect · <kbd>+</kbd>/<kbd>−</kbd> zoom.</p>`],
};
