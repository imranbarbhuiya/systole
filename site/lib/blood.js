// Just enough of Blood's grammar to colour the samples. Shiki doesn't know the language yet.
const words = "as|await|break|const|continue|else|enum|fails|fn|for|if|impl|in|is|layer|let|loop|match|mut|namespace|needs|opaque|priv|provide|pub|return|service|shareable|struct|test|throw|trait|try|catch|type|use|where|while";
export default {
  name: "blood", scopeName: "source.blood",
  patterns: [{ include: "#code" }],
  repository: {
    code: { patterns: [
      { name: "comment.line", match: "//.*$" },
      { name: "string.quoted.double", begin: '"', end: '"', patterns: [{ name: "constant.character.escape", match: "\\\\." }] },
      { name: "constant.numeric", match: "\\b\\d[\\d_]*(?:\\.\\d+)?\\b" },
      { name: "constant.language", match: "\\b(?:true|false)\\b" },
      { name: "meta.annotation", match: "@\\w+", captures: { 0: { name: "keyword.other" } } },
      { match: "\\b(fn)\\s+(\\w+)", captures: { 1: { name: "keyword.other" }, 2: { name: "entity.name.function" } } },
      { name: "keyword.other", match: `(?<![.\\w])(?:${words})\\b` },
      { match: "\\b([a-z_]\\w*)(?=\\()", captures: { 1: { name: "entity.name.function" } } },
    ] },
  },
};
