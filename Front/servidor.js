const http = require("http");
const fs = require("fs");
const path = require("path");


const PUERTO = Number(process.argv[2] || process.env.PUERTO || 8080);
const API_CENTRAL = (process.argv[3] || process.env.API_CENTRAL || "http://localhost:8000")
  .replace(/\/+$/, "");
const CARPETA = path.join(__dirname, "public");
const TIPOS = { ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8",
                ".css": "text/css; charset=utf-8", ".svg": "image/svg+xml" };


const servidor = http.createServer((pet, res) => {
  const ruta = decodeURIComponent(new URL(pet.url, "http://x").pathname);
  if (ruta === "/config.js") {
    res.writeHead(200, { "Content-Type": TIPOS[".js"], "Cache-Control": "no-store" });
    res.end(`window.API_CENTRAL = ${JSON.stringify(API_CENTRAL)};\n`);
    return;
  }


  // Ficheros de public/ (sin dejar salir de la carpeta con "../")
  const fichero = path.normalize(path.join(CARPETA, ruta === "/" ? "index.html" : ruta));
  if (!fichero.startsWith(CARPETA)) {
    res.writeHead(403).end("Prohibido");
    return;
  }
  fs.readFile(fichero, (err, datos) => {
    if (err) {
      res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" }).end("No existe");
      return;
    }
    res.writeHead(200, { "Content-Type": TIPOS[path.extname(fichero)] || "application/octet-stream" });
    res.end(datos);
  });
});
servidor.listen(PUERTO, "0.0.0.0", () => {
  console.log(`[Front] Panel en http://0.0.0.0:${PUERTO} (datos de ${API_CENTRAL})`);
});
