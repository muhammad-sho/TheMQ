"use strict";

const { copyFileSync, mkdirSync } = require("node:fs");

const icons = ["TheMq", "TheMqTrigger"];
for (const node of icons) {
  const directory = `dist/nodes/${node}`;
  mkdirSync(directory, { recursive: true });
  copyFileSync(`nodes/${node}/themq.png`, `${directory}/themq.png`);
}
