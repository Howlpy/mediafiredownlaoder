#!/usr/bin/env python3
"""
MediaFire Downloader - Descarga archivos de MediaFire con máxima velocidad.
Usa descargas paralelas y múltiples conexiones por archivo.
Uso: python mediafire_downloader.py enlaces.txt
"""

import sys
import os
import requests
from bs4 import BeautifulSoup
from urllib.parse import unquote
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading
import time

MAX_PARALLEL_DOWNLOADS = 4
CHUNKS_PER_FILE = 8 
CHUNK_SIZE = 1024 * 1024 
CONNECTION_TIMEOUT = 30
READ_TIMEOUT = 60

print_lock = threading.Lock()
progress_data = {}
progress_lock = threading.Lock()


def safe_print(*args, **kwargs):
    with print_lock:
        print(*args, **kwargs)


def get_direct_link(mediafire_url: str) -> tuple[str, str, int] | None:
    """
    Obtiene el enlace directo y tamaño del archivo.
    Retorna (url_directa, nombre_archivo, tamaño) o None.
    """
    try:
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        }

        response = requests.get(mediafire_url, headers=headers, timeout=CONNECTION_TIMEOUT)
        response.raise_for_status()

        soup = BeautifulSoup(response.text, "html.parser")
        download_button = soup.find("a", {"id": "downloadButton"})

        if download_button and download_button.get("href"):
            direct_url = download_button["href"]

            # Obtener nombre del archivo
            filename_div = soup.find("div", {"class": "filename"})
            if filename_div:
                filename = filename_div.get_text(strip=True)
            else:
                filename = unquote(direct_url.split("/")[-1].split("?")[0])

            head_resp = requests.head(direct_url, headers=headers, timeout=CONNECTION_TIMEOUT, allow_redirects=True)
            file_size = int(head_resp.headers.get("content-length", 0))

            return direct_url, filename, file_size

        error_message = soup.find("div", {"class": "error-title"})
        if error_message:
            safe_print(f"  Error: {error_message.get_text(strip=True)}")
        return None

    except requests.RequestException as e:
        safe_print(f"  Error de conexión: {e}")
        return None


def download_chunk(url: str, start: int, end: int, filepath: str, chunk_id: int, file_id: str) -> int:
    """
    Descarga una parte específica del archivo.
    """
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Range": f"bytes={start}-{end}"
    }

    try:
        response = requests.get(url, headers=headers, stream=True, timeout=(CONNECTION_TIMEOUT, READ_TIMEOUT))

        downloaded = 0
        with open(filepath, "r+b") as f:
            f.seek(start)
            for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                if chunk:
                    f.write(chunk)
                    downloaded += len(chunk)
                    with progress_lock:
                        progress_data[file_id]["downloaded"] += len(chunk)

        return downloaded
    except Exception as e:
        safe_print(f"  Chunk {chunk_id} error: {e}")
        return 0


def download_file_parallel(url: str, filename: str, file_size: int, output_dir: str, file_id: str) -> bool:
    """
    Descarga un archivo usando múltiples conexiones paralelas.
    """
    filepath = os.path.join(output_dir, filename)

    if os.path.exists(filepath) and os.path.getsize(filepath) == file_size:
        safe_print(f"  [{file_id}] '{filename}' ya existe, omitiendo...")
        return True

    with open(filepath, "wb") as f:
        f.seek(file_size - 1)
        f.write(b'\0')

    with progress_lock:
        progress_data[file_id] = {"downloaded": 0, "total": file_size, "filename": filename}

    if file_size < CHUNK_SIZE * 2:
        return download_file_simple(url, filepath, file_id)


    chunk_size = file_size // CHUNKS_PER_FILE
    ranges = []
    for i in range(CHUNKS_PER_FILE):
        start = i * chunk_size
        end = start + chunk_size - 1 if i < CHUNKS_PER_FILE - 1 else file_size - 1
        ranges.append((start, end, i))

    with ThreadPoolExecutor(max_workers=CHUNKS_PER_FILE) as executor:
        futures = [
            executor.submit(download_chunk, url, start, end, filepath, chunk_id, file_id)
            for start, end, chunk_id in ranges
        ]

        for future in as_completed(futures):
            future.result()

    actual_size = os.path.getsize(filepath)
    if actual_size != file_size:
        safe_print(f"  [{file_id}] Advertencia: tamaño incorrecto ({actual_size} vs {file_size})")
        return False

    return True


def download_file_simple(url: str, filepath: str, file_id: str) -> bool:
    """
    Descarga simple para archivos pequeños.
    """
    try:
        headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        response = requests.get(url, headers=headers, stream=True, timeout=(CONNECTION_TIMEOUT, READ_TIMEOUT))

        with open(filepath, "wb") as f:
            for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                if chunk:
                    f.write(chunk)
                    with progress_lock:
                        progress_data[file_id]["downloaded"] += len(chunk)
        return True
    except Exception as e:
        safe_print(f"  Error: {e}")
        return False


def process_link(link: str, index: int, total: int, output_dir: str) -> bool:
    """
    Procesa un enlace completo: obtiene URL directa y descarga.
    """
    file_id = f"{index}/{total}"
    safe_print(f"[{file_id}] Obteniendo enlace: {link[:60]}...")

    result = get_direct_link(link)
    if not result:
        safe_print(f"[{file_id}] FALLIDO - No se pudo obtener enlace directo")
        return False

    direct_url, filename, file_size = result
    size_mb = file_size / (1024 * 1024)
    safe_print(f"[{file_id}] Descargando: {filename} ({size_mb:.1f} MB)")

    success = download_file_parallel(direct_url, filename, file_size, output_dir, file_id)

    if success:
        safe_print(f"[{file_id}] COMPLETADO: {filename}")
    else:
        safe_print(f"[{file_id}] FALLIDO: {filename}")

    return success


def progress_monitor():
    """
    Muestra el progreso de todas las descargas activas.
    """
    while True:
        time.sleep(0.5)
        with progress_lock:
            if not progress_data:
                continue

            lines = []
            total_downloaded = 0
            total_size = 0

            for file_id, data in list(progress_data.items()):
                downloaded = data["downloaded"]
                total = data["total"]
                total_downloaded += downloaded
                total_size += total

                if total > 0:
                    percent = (downloaded / total) * 100
                    speed_indicator = "=" * int(percent // 5) + ">" if percent < 100 else "=" * 20
                    lines.append(f"  {file_id}: [{speed_indicator:<20}] {percent:.0f}%")

            if total_size > 0:
                total_percent = (total_downloaded / total_size) * 100
                total_mb = total_downloaded / (1024 * 1024)
                size_mb = total_size / (1024 * 1024)
                status = f"\r  Total: {total_mb:.1f}/{size_mb:.1f} MB ({total_percent:.0f}%)    "
                print(status, end="", flush=True)


def load_links(filepath: str) -> list[str]:
    """
    Carga los enlaces desde un archivo de texto.
    """
    links = []
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "mediafire.com" in line:
                    links.append(line)
    except FileNotFoundError:
        print(f"Error: No se encontró el archivo '{filepath}'")
        sys.exit(1)
    return links


def main():
    if len(sys.argv) < 2:
        print("MediaFire Downloader")
        print("-" * 50)
        print("Uso: python mediafire_downloader.py <archivo_enlaces.txt> [directorio_salida]")
        print(f"\nConfiguración actual:")
        print(f"  - Descargas simultáneas: {MAX_PARALLEL_DOWNLOADS}")
        print(f"  - Conexiones por archivo: {CHUNKS_PER_FILE}")
        sys.exit(1)

    links_file = sys.argv[1]
    output_dir = sys.argv[2] if len(sys.argv) > 2 else "descargas"

    os.makedirs(output_dir, exist_ok=True)

    print("MediaFire Downloader - Modo Alta Velocidad")
    print("=" * 50)
    print(f"Archivo de enlaces: {links_file}")
    print(f"Directorio de salida: {output_dir}")
    print(f"Descargas paralelas: {MAX_PARALLEL_DOWNLOADS}")
    print(f"Conexiones por archivo: {CHUNKS_PER_FILE}")
    print("=" * 50)

    links = load_links(links_file)

    if not links:
        print("No se encontraron enlaces válidos.")
        sys.exit(1)

    print(f"Enlaces encontrados: {len(links)}\n")

    monitor_thread = threading.Thread(target=progress_monitor, daemon=True)
    monitor_thread.start()

    successful = 0
    failed = 0

    # Descargar múltiples archivos en paralelo
    with ThreadPoolExecutor(max_workers=MAX_PARALLEL_DOWNLOADS) as executor:
        futures = {
            executor.submit(process_link, link, i, len(links), output_dir): link
            for i, link in enumerate(links, 1)
        }

        for future in as_completed(futures):
            if future.result():
                successful += 1
            else:
                failed += 1

    print("\n" + "=" * 50)
    print(f"RESUMEN: {successful}/{len(links)} completados")
    if failed > 0:
        print(f"Fallidos: {failed}")
    print(f"Archivos guardados en: {output_dir}/")


if __name__ == "__main__":
    main()
