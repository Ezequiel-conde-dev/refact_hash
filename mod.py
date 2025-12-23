
import os
import re
from typing import Optional, List
from datetime import datetime


def handle_special_cases(filename: str) -> str:
    """
    Maneja casos especiales de nombres de archivos usando expresiones regulares.
    Diseño:
    - Validaciones tempranas
    - IF / ELIF por familia de archivo
    - Regex estrictos
    - Errores explícitos y entendibles
    """
    if filename is None:
        raise ValueError("FILENAME_ERROR: El nombre del archivo no puede ser None.")

    clean_filename = filename.strip()
    if not clean_filename:
        raise ValueError("FILENAME_ERROR: El nombre del archivo no puede estar vacío.")

    filename_upper = clean_filename.upper()
    filename_lower = clean_filename.lower()

    #----------------------------------------------------------
    # 1. CASO R
    if filename_upper.startswith("R1"):
        
        r_pattern = re.compile(r"""^(R\d+)_(\d{8})(?:\.IPM.*)?$""",re.IGNORECASE | re.VERBOSE)
        match = r_pattern.match(clean_filename)

        if not match:
            raise ValueError(
                f"Error archivo: '{clean_filename}' No cumple con el formato R<digitos>_YYYYMMDD[.IPM]* "
            )

        r_number, date_part = match.groups()

        try:
            datetime.strptime(date_part, "%Y%m%d")
        except ValueError:
            raise ValueError(
                f"INVALID_DATE: La fecha '{date_part}' en '{clean_filename}' no es válida."
            )

        last_five = r_number[-5:]
        return f"{r_number}_{date_part}_{last_five}"

    # ==========================================================
    # 5. FALLBACK FINAL
    # ==========================================================
    # Si no coincide con ningún patrón, devolvemos None para que
    # el llamador sepa que no es un caso especial.
    return None


def normalize_filename(base_name: str) -> str:
    """
    Normalización interna de nombres de archivo basada en fechas.
    Solo maneja patrones estándar. Casos especiales se manejan en el llamador.
    """

    if not base_name or not base_name.strip():
        raise ValueError("El nombre base no puede estar vacío.")

    base_name = base_name.strip()

    # ==========================================================
    # 1. YYYYMMDD (estricto)
    # ==========================================================
    match = re.search(r"^(?P<prefix>.*?)[_\- ](?P<date>\d{8})(?P<suffix>_[A-Za-z0-9]+)?$",base_name)

    if match:
        prefix = re.sub(r"\s+", "_", match.group("prefix").strip()).rstrip("_-")
        date_part = match.group("date")
        suffix = match.group("suffix") or ""

        try:
            datetime.strptime(date_part, "%Y%m%d")
            return f"{prefix}_{date_part}{suffix}"
        except ValueError:
            pass  # seguimos buscando otros formatos

    # ==========================================================
    # 2. YYYY_MM_DD
    # ==========================================================
    match = re.search(r"^(?P<prefix>.*?)[_\- ](?P<year>\d{4})[_\- ](?P<month>\d{2})[_\- ](?P<day>\d{2})(?P<p_suffix>_P)?$",base_name)

    if match:
        prefix = re.sub(r"\s+", "_", match.group("prefix").strip()).rstrip("_-")
        year, month, day = match.group("year", "month", "day")
        suffix = "_P" if match.group("p_suffix") else ""

        try:
            datetime.strptime(f"{year}{month}{day}", "%Y%m%d")
            return f"{prefix}_{year}{month}{day}{suffix}"
        except ValueError:
            pass

    
    # ==========================================================
    # 2. DDMMYYYY
    # ==========================================================
    match = re.search(r"^(?P<prefix>.*?)[_\- ](?P<date>\d{8})$",base_name)

    if match:
        prefix = re.sub(r"\s+", "_", match.group("prefix").strip()).rstrip("_-")
        date_part = match.group("date")

        day = date_part[:2]
        month = date_part[2:4]
        year = date_part[4:]

        try:
            parsed_date = datetime.strptime(f"{year}{month}{day}", "%Y%m%d")
            normalized_date = parsed_date.strftime("%Y%m%d")
            return f"{prefix}_{normalized_date}"
        except ValueError:
            pass

    # ==========================================================
    # 3. YYYYMM o MMYYYY (6 dígitos)
    # ==========================================================
    match = re.search(r"^(?P<prefix>.*?)[_\- ](?P<digits>\d{6})$",base_name)

    if match:
        prefix = re.sub(r"\s+", "_", match.group("prefix").strip()).rstrip("_-")
        digits = match.group("digits")

        yyyy, mm = digits[:4], digits[4:]
        try:
            datetime.strptime(f"{yyyy}{mm}01", "%Y%m%d")
            return f"{prefix}_{yyyy}{mm}01"
        except ValueError:
            # intentamos MMYYYY
            mm, yyyy = digits[:2], digits[2:]
            try:
                datetime.strptime(f"{yyyy}{mm}01", "%Y%m%d")
                return f"{prefix}_{yyyy}{mm}01"
            except ValueError:
                pass

    # ==========================================================
    # 4. FALLBACK FINAL
    # ==========================================================
    raise ValueError(
        f"No se detectó un formato de fecha estándar en '{base_name}'"
    )
