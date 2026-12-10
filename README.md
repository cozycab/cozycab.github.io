# COZYCAB App (PWA)

Statische Web-App, kein Build-Schritt. Vertrag mit der Box: `../doku/mqtt-schema.md`.

| Datei | Zweck |
|---|---|
| `index.html` | Oberfläche + Styles (hell/dunkel nur über Theme-Variablen) |
| `app.js` | Logik: MQTT über wss (MQTT.js 5.10.1 vom CDN), Demo-Box, QR-Scan (BarcodeDetector oder jsQR) |
| `sw.js` | Service Worker: App-Dateien „Netz zuerst“, CDN-Bibliotheken aus dem Cache → startet auch ohne Netz |
| `manifest.webmanifest`, `icons/` | Installierbarkeit (Home-Bildschirm-Icon, Vollbild) |

## Lokal ansehen
Vorschau-Server `cozycab-app` (Claude-Code `launch.json`, Port 8770) → `http://localhost:8770/app/?demo`.
`?demo` startet direkt den Demo-Modus mit Testdaten.

## QR-Code für eine Box
`../werkzeuge/qr-einrichtung.html` (lokal öffnen). Ergibt `https://<app-adresse>/#c=<base64url-JSON>`.

## Veröffentlichen (später, GitHub Pages)
Inhalt dieses Ordners in ein Repo legen, Pages einschalten. Bei jeder Änderung `VERSION` in `sw.js`
hochzählen, damit alte Caches verschwinden. HTTPS ist Pflicht (Kamera, Service Worker).

## Noch offen
- Ende-zu-Ende-Test mit echtem Broker (HiveMQ) + Schreibtisch-ESP32 mit Baustein „A“.
- Push-Warnungen bei geschlossener App (braucht Zusatzdienst).
