// Draws one Too Simple frame from the text in the input box.
(function () {
  var input = document.getElementById("text");
  var bar = document.getElementById("bar");
  var note = document.getElementById("note");
  var say = bar.dataset;
  var padding = 3;
  function hex(n) { return n.toString(16).padStart(2, "0"); }
  function draw(part, bytes) {
    var el = bar.querySelector("." + part);
    el.querySelector(".cells").replaceChildren.apply(el.querySelector(".cells"), bytes.map(function (n) {
      var b = document.createElement("b");
      b.textContent = hex(n);
      return b;
    }));
    el.hidden = bytes.length === 0;
    el.querySelector("span").textContent = (bytes.length === 1 ? say.one : say.many).replace("{n}", bytes.length);
    return bytes;
  }
  // Shrinks the cells so the frame stays on one line, unless they would get too small to read.
  function fit(count) {
    bar.style.removeProperty("--cell");
    var room = bar.clientWidth / count;
    var cell = bar.querySelector("b").offsetWidth;
    if (room < cell && room >= 38) bar.style.setProperty("--cell", Math.floor(room) + "px");
  }
  function update() {
    var data = Array.from(new TextEncoder().encode(input.value));
    var all = [].concat(
      draw("len", [data.length >> 8, data.length & 255]),
      draw("padlen", [0, padding]),
      draw("data", data),
      draw("pad", new Array(padding).fill(0))
    );
    fit(all.length);
    bar.setAttribute("aria-label", say.label + " " + all.map(hex).join(" "));
    note.textContent = data.length ? note.dataset.full : note.dataset.empty;
  }
  input.addEventListener("input", update);
  window.addEventListener("resize", update);
  update();

  var button = document.getElementById("copy");
  button.hidden = false;
  button.addEventListener("click", function () {
    navigator.clipboard.writeText(document.getElementById("command").textContent).then(function () {
      button.textContent = button.dataset.done;
      setTimeout(function () { button.textContent = button.dataset.copy; }, 1600);
    });
  });
})();
