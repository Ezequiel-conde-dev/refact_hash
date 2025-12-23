# Versao 5: 2025-05-24 13:00:00
#### CODIDO PROCESSAMENTO #######
import os
import json
import boto3
import pandas as pd
import numpy as np
from datetime import datetime, timezone, timedelta
from io import StringIO
import sys
from pathlib import Path, PureWindowsPath
import re
from botocore.exceptions import ClientError, NoCredentialsError, PartialCredentialsError
import base64
import csv
import hashlib
import subprocess
import argparse
from special_functions import *
from modified_filename_output import *
from boto3.s3.transfer import TransferConfig
from typing import Optional, Dict, List, Tuple, Any, Callable, Union
from botocore.config import Config
import io
from urllib.parse import urlencode
import builtins

# Función                        | Categoría         | Contexto de Uso          |libreria_extra
# -------------------------------|-------------------|--------------------------|--------------------------
# apply_hash                     | Transformación    | process_file_generic    
# drop_columns                   | Transformación    | process_file_generic
# rename_columns                 | Transformación    | process_file_generic
# add_columns                    | Transformación    | process_file_generic
# clean_column                   | Limpieza          | process_file_generic
# dateFormat                     | Limpieza          | process_file_generic     
# apply_special_functions        | Lógica Avanzada   | process_file_generic     /special_functions.py (Bucket S3)
# extract_fecha_ref              | Lógica de Negocio | process_file_generic
# defined_filename_output        | Naming            | process_file_generic     /modified_filname_ouput.py (Bucket S3)
# count_lines_in_s3_file         | I/O (S3)          | process_file_generic
# save_to_s3_transient_zone      | I/O (S3)          | process_file_generic
# clear_s3_prefix                | I/O (S3)          | process_file_generic
# save_statistics_initial        | Métricas          | process_file_generic
# save_statistics_final          | Métricas          | process_file_generic
# generate_tracking_results      | Métricas          | process_file_generic
# get_number_of_columns          | Métricas          | process_file_generic
# publish_message_to_sns         | Alertas           | send_mail_exception
# parse_filename                 | Auxiliar          | (Uso interno)
# ==============================================================================


def get_secret():
    """
    HPE: 001
    Descripción: Recupera las credenciales y configuraciones almacenadas en AWS Secrets Manager.
    Manejo de errores: Captura errores específicos de AWS Secrets Manager (como credenciales faltantes,
    secretos inexistentes, o permisos denegados) y errores de formato JSON.
    """
    secret_name = "oca-pipeline-glue"
    region_name = "us-east-1"

    try:
        # Crea una sesión y cliente de boto3
        session = boto3.session.Session()
        client = session.client(service_name="secretsmanager", region_name=region_name)

        # Intenta recuperar el valor del secreto
        get_secret_value_response = client.get_secret_value(SecretId=secret_name)

        # Procesa la respuesta (cadena o binario)
        if "SecretString" in get_secret_value_response:
            secret = json.loads(get_secret_value_response["SecretString"])
            return secret
        else:
            decoded_binary_secret = base64.b64decode(
                get_secret_value_response["SecretBinary"]
            )
            return json.loads(decoded_binary_secret)

    except ClientError as e:
        # Maneja errores específicos de la API de Secrets Manager
        error_code = e.response["Error"]["Code"]
        error_message = ""
        if error_code == "DecryptionFailureException":
            # Secrets Manager no puede descifrar el secreto usando la clave KMS especificada
            error_message = f"Error de descifrado con KMS. Verifique la clave KMS utilizada para '{secret_name}'."
        elif error_code == "InternalServiceErrorException":
            # Ocurrió un error en el servicio interno de AWS Secrets Manager
            error_message = "Error interno del servicio AWS Secrets Manager."
        elif error_code == "InvalidParameterException":
            # Parámetro de solicitud no válido (ej. nombre de secreto incorrecto)
            error_message = (
                "Parámetro de solicitud no válido. Verifique el nombre del secreto."
            )
        elif error_code == "InvalidRequestException":
            # Solicitud no válida (ej. operaciones en un secreto que está siendo eliminado)
            error_message = "Solicitud no válida para el estado actual del secreto."
        elif error_code == "ResourceNotFoundException":
            # El secreto con el nombre especificado no existe
            error_message = (
                f"Secreto '{secret_name}' no encontrado en la región '{region_name}'."
            )
        elif error_code == "AccessDeniedException":
            # Credenciales no tienen permisos para acceder al secreto
            error_message = f"Acceso denegado. Verifique los permisos IAM para acceder a '{secret_name}'."
        else:
            # Otros errores de cliente de boto3
            error_message = f"Error inesperado de AWS Secrets Manager: {e.response['Error']['Message']}"

        full_error = f"Error al recuperar secrets: {error_message} - Verifique la configuración de AWS."
        print(full_error)
        raise RuntimeError(full_error) from e

    except json.JSONDecodeError as e:
        # Maneja errores si el secreto no es un JSON válido
        full_error = f"Error al decodificar JSON del secreto '{secret_name}': {e} - Verifique el formato del valor almacenado en AWS Secrets Manager."
        print(full_error)
        raise RuntimeError(full_error) from e

    except Exception as e:
        # Maneja cualquier otra excepción no capturada anteriormente (ej. problemas de red, configuración de boto3)
        full_error = f"Ocurrió un error inesperado: {str(e)} - Verifique las variables de entorno, red o credenciales de AWS."
        print(full_error)
        raise RuntimeError(full_error) from e


def load_json_s3(bucket_name, s3_key):
    """
    HPE: 002
    Descripción: Carga un archivo JSON desde un bucket S3 y lo retorna como diccionario.
    Manejo de errores: Captura errores específicos de S3 (permisos, archivo no encontrado) y errores
    de formato JSON. Si falla, imprime el error, notifica por un medio externo y retorna None.
    """
    s3_client = boto3.client("s3")

    try:
        # Intenta obtener el objeto de S3
        response = s3_client.get_object(Bucket=bucket_name, Key=s3_key)

        # Lee y decodifica el cuerpo del objeto
        file_content = response["Body"].read().decode("utf-8")
        json_content = json.loads(file_content)

        if isinstance(json_content, list):
            if json_content:
                return json_content[0]
            else:
                # Manejar caso de lista vacía si es necesario
                error_message = f"El archivo S3 '{s3_key}' en '{bucket_name}' estaba vacío o contenía una lista vacía."
                print(error_message)
                return None

        return json_content

    except ClientError as e:
        # Maneja errores específicos de la API de S3 (boto3)
        error_code = e.response["Error"]["Code"]
        if error_code == "NoSuchKey":
            # El archivo no existe
            error_message = f"Error: El archivo '{s3_key}' no fue encontrado en el bucket '{bucket_name}'."
        elif error_code == "AccessDenied":
            # Problemas de permisos IAM
            error_message = f"Error de acceso: Permisos insuficientes para leer '{s3_key}' en el bucket '{bucket_name}'. Revise las políticas IAM."
        else:
            # Otros errores de cliente de S3
            error_message = f"Error inesperado de S3 ({error_code}): {e.response['Error']['Message']}"

        full_error = f"Erro ao carregar arquivo JSON do S3: {error_message} - Verifique a configuração de S3."
        print(full_error)
        # send_error_email("Error de Carga S3", full_error) # Notificación externa
        return None

    except json.JSONDecodeError as e:
        # Maneja errores si el contenido del archivo no es un JSON válido
        full_error = f"Error al decodificar JSON del archivo '{s3_key}': {e} - Verifique el formato del archivo en S3."
        print(full_error)
        # send_error_email("Error de Carga S3", full_error) # Notificación externa
        return None

    except Exception as e:
        # Maneja cualquier otra excepción no capturada anteriormente (ej. problemas de red)
        full_error = f"Ocurrió un error inesperado al cargar S3: {str(e)} - Verifique las variables de entorno o la conexión de red."
        print(full_error)
        # send_error_email("Error Inesperado de Carga S3", full_error) # Notificación externa
        return None


def hash_deterministic(valor: str):
    """
    HPE: 003
    Descripción: Aplica la función hash nativa de Python a un valor específico.
    Uso: Se utiliza en HPE: 004.
    Manejo de errores: No tiene manejo de errores, retorna el hash directamente porque se utiliza en una iteración de columna.
    """
    try:
        return hash(valor)
    except TypeError:
        return None


def apply_hash(data, columns_str) -> pd.DataFrame:
    """
    HPE: 004
    Descripción: Aplica hash a las columnas especificadas de un DataFrame.
    Uso: Se utiliza en HPE: 028.
    Manejo de errores: Si falla, imprime el error y retorna el DataFrame original (NO notifica por mail).
    """
    if not isinstance(data, pd.DataFrame):
        raise TypeError("El argumento 'data' debe ser un objeto pandas.DataFrame.")

    if not isinstance(columns_str, str) or not columns_str.strip():
        raise ValueError(
            "El argumento 'columns_str' debe ser una cadena no vacía de nombres de columnas separados por comas."
        )

    columns = [col.strip() for col in columns_str.split(",") if col.strip()]

    if not columns:
        raise ValueError(
            "No se encontraron nombres de columnas válidos en 'columns_str'."
        )
    try:
        for column in columns:
            if column in data.columns:
                try:
                    data[column] = data[column].apply(lambda x: hash_deterministic(x))
                except Exception as e_apply:
                    raise RuntimeError(
                        f"Error al aplicar hash en la columna '{column}': {e_apply}"
                    ) from e_apply
            else:
                raise ValueError(
                    f"Advertencia: La columna '{column}' no existe en el DataFrame."
                )

    except Exception as e:
        raise RuntimeError(
            f"Ocurrió un error inesperado durante el proceso de hashing: {e}"
        ) from e

    return data


def drop_columns(data: pd.DataFrame, columns: list) -> pd.DataFrame:
    """
    HPE: 005
    Descripción: Elimina columnas especificadas de un DataFrame si existen.
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Si falla, lanza una excepción (TypeError, ValueError o RuntimeError).
    """
    if not isinstance(data, pd.DataFrame):
        raise TypeError("El argumento 'data' debe ser un objeto pandas.DataFrame.")

    if not isinstance(columns, list):
        raise TypeError(
            "El argumento 'columns' debe ser una lista de nombres de columnas (strings)."
        )

    # Identificar las columnas a eliminar que realmente existen
    columns_to_drop = [col for col in columns if col in data.columns]

    if not columns_to_drop:
        print(
            "Advertencia: Ninguna de las columnas especificadas existe en el DataFrame. Retornando el DataFrame original."
        )
        return data
    try:
        # Intentar la operación de eliminación
        # El uso de 'columns_to_drop' garantiza que no fallará por KeyError.
        data_dropped = data.drop(columns=columns_to_drop)
        return data_dropped
    except Exception as e:
        # Capturar cualquier otro error inesperado (poco probable aquí debido a la validación previa)
        raise RuntimeError(
            f"Ocurrió un error inesperado al intentar eliminar las columnas: {e}"
        ) from e

    return data.drop(columns=[col for col in columns if col in data.columns])


def rename_columns(data: pd.DataFrame, columns_mapping: dict) -> pd.DataFrame:
    """
    HPE: 006
    Descripción: Renombra columnas de un DataFrame según el mapeo proporcionado.
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Si falla, lanza una excepción (TypeError, ValueError o RuntimeError).
    """

    if not isinstance(data, pd.DataFrame):
        raise TypeError("El argumento 'data' debe ser un objeto pandas.DataFrame.")

    if not isinstance(columns_mapping, dict) or not columns_mapping:
        raise ValueError(
            "El argumento 'columns_mapping' debe ser un diccionario no vacío que mapee nombres antiguos a nuevos."
        )

    for old_name, new_name in columns_mapping.items():
        if not isinstance(old_name, str) or not isinstance(new_name, str):
            raise TypeError(
                f"Las claves y valores en 'columns_mapping' deben ser strings. Encontrado: {type(old_name).__name__}->{type(new_name).__name__}"
            )

    # Verificar si todas las columnas a renombrar existen en el DataFrame
    missing_columns = [col for col in columns_mapping.keys() if col not in data.columns]
    if missing_columns:
        raise ValueError(
            f"Las siguientes columnas a renombrar no existen en el DataFrame: {missing_columns}"
        )
    try:
        data_renamed = data.rename(columns=columns_mapping)
        return data_renamed

    except Exception as e:
        raise RuntimeError(
            f"Ocurrió un error inesperado al intentar renombrar las columnas: {e}"
        ) from e


def add_columns(data: pd.DataFrame, add_columns_string: str) -> pd.DataFrame:
    """
    HPE: 007
    Descripción: Agrega nuevas columnas al DataFrame con valores por defecto.
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Si falla, lanza una excepción (TypeError, ValueError o RuntimeError).
    """
    if not isinstance(data, pd.DataFrame):
        raise TypeError("El argumento 'data' debe ser un objeto pandas.DataFrame.")

    if not isinstance(add_columns_string, str) or not add_columns_string.strip():
        return data

    columns_to_add = {}
    try:
        for pair in add_columns_string.split(","):
            pair = pair.strip()
            if not pair:
                continue

            if ":" in pair:
                parts = pair.split(":", 1)
                col_name = parts[0].strip()
                default_value = parts[1].strip()
            else:
                col_name = pair.strip()
                default_value = ""

            if not col_name:
                raise ValueError(f"Nombre de columna vacío en la definición: '{pair}'")

            columns_to_add[col_name] = default_value

    except Exception as e_parsing:
        raise ValueError(
            f"Error al analizar la cadena 'add_columns_string'. Formato incorrecto cerca de '{pair}': {e_parsing}"
        ) from e_parsing

    if not columns_to_add:
        print(
            "Advertencia: No se encontraron pares válidos columna:valor por defecto. Retornando el DataFrame original."
        )
        return data

    try:
        for col, default in columns_to_add.items():
            data[col] = default

        return data

    except Exception as e:
        raise RuntimeError(
            f"Ocurrió un error inesperado al intentar añadir las columnas: {e}"
        ) from e


def dateFormat(df: pd.DataFrame, date_format_params: str) -> pd.DataFrame:
    """
    HPE: 008
    Descripción: Convierte el formato de fechas en las columnas especificadas del DataFrame.
    Args:
        df (pd.DataFrame): DataFrame pandas.
        date_format_params (str): String en formato "columna:formato_entrada:formato_salida[,columna:formato_entrada:formato_salida]".
    Returns:
        pd.DataFrame: DataFrame con las columnas de fecha convertidas.
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Si falla, lanza una excepción (TypeError, ValueError o RuntimeError).
    """

    if not isinstance(df, pd.DataFrame):
        raise TypeError("El argumento 'df' debe ser un objeto pandas.DataFrame.")

    if not isinstance(date_format_params, str) or not date_format_params.strip():
        return df

    try:
        columns_to_process = date_format_params.split(",")

        for column_config in columns_to_process:
            column_config_stripped = column_config.strip()
            if not column_config_stripped:
                continue

            parts = column_config_stripped.split(":")
            if len(parts) != 3:
                raise ValueError(
                    f"Formato de parámetros incorrecto para '{column_config_stripped}'. Se espera 'columna:formato_entrada:formato_salida'."
                )

            column_name, input_format, output_format = [x.strip() for x in parts]

            if column_name not in df.columns:
                print(
                    f"Advertencia: Columna '{column_name}' no encontrada en el DataFrame. Saltando esta configuración."
                )
                continue

            print(
                f"--> Procesando columna: {column_name} ({input_format} -> {output_format})"
            )

            try:
                temp_datetime = pd.to_datetime(
                    df[column_name], format=input_format, errors="coerce"
                )
                df[column_name] = temp_datetime.dt.strftime(output_format)
                df[column_name] = df[column_name].fillna("")

            except Exception as e_apply:
                raise RuntimeError(
                    f"Error vectorizado al convertir la columna '{column_name}': {e_apply}"
                ) from e_apply

            print(f" Conversión concluida para columna: {column_name}")

        return df

    except Exception as e:
        error_message = (
            f"Ocurrió un error grave durante la conversión de fechas.\n"
            f"Parámetros utilizados: {date_format_params}\n"
            f"Detalle del error: {str(e)}"
        )
        print("-" * 40)
        print("ERROR EN dateFormat:")
        print(error_message)
        print("-" * 40)
        raise RuntimeError(error_message) from e


def count_lines_in_s3_file(bucket: str, file_key: str) -> int:
    """
    HPE: 009
    Descripción: Cuenta el número de líneas en un archivo almacenado en S3.
    Args:
        bucket (str): Nombre del bucket de S3.
        file_key (str): Clave del archivo en S3.
    Returns:
        int: Número total de líneas en el archivo.
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Lanza excepciones específicas para problemas de S3, credenciales, E/S, etc.
    """
    if not isinstance(bucket, str) or not bucket.strip():
        raise ValueError("El nombre del bucket no puede estar vacío.")

    if not isinstance(file_key, str) or not file_key.strip():
        raise ValueError("La clave del archivo (file_key) no puede estar vacía.")
    s3_client = None
    try:
        s3_client = boto3.client("s3")
        response = s3_client.get_object(Bucket=bucket, Key=file_key)

        chunk_size = 1024 * 1024  # 1MB por chunk
        line_count = 0
        remainder = ""
        for chunk in response["Body"].iter_chunks(chunk_size=chunk_size):
            # Intentar decodificación con múltiples codificaciones comunes
            try:
                content = chunk.decode("utf-8")
            except UnicodeDecodeError:
                try:
                    content = chunk.decode("windows-1252")
                except UnicodeDecodeError:
                    # Usar Latin-1 como último recurso y manejar errores de reemplazo
                    content = chunk.decode("ISO-8859-1", errors="replace")

            content = remainder + content
            lines = content.split("\n")

            # Guarda la última línea parcial para el próximo chunk
            remainder = lines[-1]

            # Cuenta las líneas completas en este chunk
            line_count += len(lines) - 1

        # Adiciona la última línea si no está vacía
        if remainder:
            line_count += 1

        print(f"Total de líneas en el archivo {file_key}: {line_count}")
        return line_count

    except NoCredentialsError as e:
        raise RuntimeError(
            "No se encontraron credenciales de AWS. Asegúrese de configurar AWS CLI o variables de entorno."
        ) from e
    except PartialCredentialsError as e:
        raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
    except ClientError as e:
        # Captura errores específicos de S3 como 404 Not Found, 403 Forbidden, etc.
        error_code = e.response.get("Error", {}).get("Code")
        if error_code == "NoSuchKey":
            raise FileNotFoundError(
                f"El archivo S3 no existe: s3://{bucket}/{file_key}"
            ) from e
        elif error_code == "NoSuchBucket":
            raise FileNotFoundError(f"El bucket S3 no existe: '{bucket}'") from e
        elif error_code == "AccessDenied":
            raise PermissionError(
                f"Acceso denegado para leer s3://{bucket}/{file_key}. Verifique los permisos IAM."
            ) from e
        else:
            raise RuntimeError(
                f"Error específico de cliente S3: {e.response['Error']['Message']}"
            ) from e
    except (IOError, OSError) as e:
        raise RuntimeError(
            f"Error de E/S o del sistema al procesar el flujo de datos de S3: {str(e)}"
        ) from e
    except Exception as e:
        # Capturar cualquier otro error inesperado y relanzarlo como RuntimeError
        error_message = f"Ocurrió un error inesperado al contar líneas en s3://{bucket}/{file_key}: {str(e)}"
        print(error_message)
        raise RuntimeError(error_message) from e


def extract_fecha_ref(str_arquivo: str, invert_date: bool = False, short_date: bool = False) -> str:
    """
    HPE: 010
    Descripción: Extrae la fecha de referencia del nombre del archivo usando expresiones regulares.
    Args:
        str_arquivo (str): Nombre del archivo para extraer la fecha.
        invert_date (bool, opcional): Si es True, invierte el orden (DDMMYYYY/MMYYYY). Por defecto es False (YYYYMMDD/YYYYMM).
        short_date (bool, opcional): Si es True, busca un patrón de 6 dígitos (YYYYMM/MMYYYY). Por defecto es False (8 dígitos).
    Returns:
        str: La fecha extraída en formato YYYYMMDD.
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Lanza TypeError o ValueError si la entrada es inválida o si no se encuentra un patrón de fecha válido.
    """
    if not isinstance(str_arquivo, str) or not str_arquivo.strip():
        raise TypeError("El argumento 'str_arquivo' debe ser una cadena no vacía.")
    if not isinstance(invert_date, bool) or not isinstance(short_date, bool):
        raise TypeError(
            "Los argumentos 'invert_date' y 'short_date' deben ser booleanos."
        )

    def _try(num_digits: int, invert_date_flag: bool):
        # Configurar formatos según longitud e invert_date
        if num_digits == 6:
            input_format = "%m%Y" if invert_date_flag else "%Y%m"
            pattern_description = "MMYYYY" if invert_date_flag else "YYYYMM"
        else:  # 8 dígitos
            input_format = "%d%m%Y" if invert_date_flag else "%Y%m%d"
            pattern_description = "DDMMYYYY" if invert_date_flag else "YYYYMMDD"

        # Buscar secuencias del tamaño solicitado
        file_findall = re.findall(rf"\d{{{num_digits}}}", str_arquivo)
        if not file_findall:
            raise ValueError(
                f"No se encontraron secuencias de {num_digits} dígitos ({pattern_description}) en el nombre del archivo: '{str_arquivo}'"
            )

        # Filtrar bloques que no pertenezcan a una secuencia mayor
        validadet_fecha_ref = [
            data
            for data in file_findall
            if re.search(rf"\D{re.escape(data)}\D", f"_{str_arquivo}_")
        ]

        if not validadet_fecha_ref:
            raise ValueError(
                f"No se pudo aislar una fecha de referencia válida ({pattern_description}) en el archivo: '{str_arquivo}'"
            )

        fecha_str = validadet_fecha_ref[-1]
        parsed_date = datetime.strptime(fecha_str, input_format)

        # Si era formato corto, fijar día 01
        if num_digits == 6:
            parsed_date = parsed_date.replace(day=1)

        return parsed_date.strftime("%Y%m%d")

    try:
        # Primero lo que pide el parámetro short_date
        primary_len = 6 if short_date else 8
        try:
            return _try(primary_len, invert_date)
        except ValueError:
            # Si no se pidió short_date y no hay 8 dígitos, intentar 6 dígitos
            if not short_date:
                return _try(6, invert_date)
            raise

        except ValueError as e:
            error_message = (
                f"Error de validación al extraer fecha de '{str_arquivo}': {str(e)}"
            )

        print(f"ERROR: {error_message}")
        raise ValueError(error_message) from e

    except Exception as e_general:
        error_message = f"Ocurrió un error inesperado al extraer la fecha de referencia de '{str_arquivo}': {str(e_general)}"
        print(f"ERROR: {error_message}")


def save_to_s3_transient_zone(bucket_name: str, key: str, data: pd.DataFrame):
    """
    HPE: 011
    Descripción: Guarda un DataFrame como CSV en la zona transitoria de S3.
    Args:
        bucket_name (str): Nombre del bucket de S3.
        key (str): Clave del archivo de destino.
        data (pd.DataFrame): El DataFrame que se guardará.
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Lanza excepciones específicas para problemas de S3, credenciales, E/S o validación.
    """

    if not isinstance(bucket_name, str) or not bucket_name.strip():
        raise ValueError("El nombre del bucket no puede estar vacío.")

    if not isinstance(key, str) or not key.strip():
        raise ValueError("La clave del archivo (key) no puede estar vacía.")

    if not isinstance(data, pd.DataFrame):
        raise TypeError("El argumento 'data' debe ser un objeto pandas.DataFrame.")

    s3_client = None
    try:
        # Inicializar el cliente S3
        s3_client = boto3.client("s3")

        # --- 2. Preparación de los datos (dentro del try por si falla la serialización) ---
        buffer = StringIO()
        try:
            # Intentar convertir el DataFrame a CSV. Esto puede fallar si los datos son extraños.
            data.to_csv(buffer, index=False, sep=";")
        except Exception as e_csv:
            raise RuntimeError(
                f"Error al serializar el DataFrame a CSV: {e_csv}"
            ) from e_csv

        buffer.seek(0)
        csv_data_value = buffer.getvalue()

        # --- 3. Operación S3 (manejo de errores específicos de AWS) ---
        s3_client.put_object(Bucket=bucket_name, Key=key, Body=csv_data_value)

        print(f"Archivo guardado con éxito en S3: s3://{bucket_name}/{key}")

    except NoCredentialsError as e:
        raise RuntimeError(
            "No se encontraron credenciales de AWS. Configure AWS CLI o variables de entorno."
        ) from e
    except PartialCredentialsError as e:
        raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
    except ClientError as e:
        # Captura errores específicos de S3 como 403 Forbidden, 404 Not Found (aunque put_object no suele dar 404 si el bucket existe), etc.
        error_code = e.response.get("Error", {}).get("Code")
        if error_code == "AccessDenied":
            raise PermissionError(
                f"Acceso denegado para escribir en s3://{bucket_name}/{key}. Verifique permisos IAM o políticas de bucket."
            ) from e
        else:
            raise RuntimeError(
                f"Error específico de cliente S3 al subir objeto: {e.response['Error']['Message']}"
            ) from e
    except (IOError, OSError) as e:
        raise RuntimeError(
            f"Error de E/S o del sistema al manejar el buffer de datos: {str(e)}"
        ) from e
    except Exception as e:
        # Capturar cualquier otro error inesperado y relanzarlo como RuntimeError
        error_message = (
            f"Ocurrió un error inesperado al guardar s3://{bucket_name}/{key}: {str(e)}"
        )
        print(f"ERROR: {error_message}")
        raise RuntimeError(error_message) from e


def save_largefile_to_s3_transient_zone(bucket_name: str, key: str, data: pd.DataFrame):
    """
    HPE: 012
    Descripción: Guarda archivos grandes en S3 utilizando multipart upload.
    Args:
        bucket_name (str): Nombre del bucket de S3.
        key (str): Clave del archivo de destino.
        data (pd.DataFrame): El DataFrame que se guardará.
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Lanza excepciones específicas para problemas de S3, credenciales, E/S o validación.
    """
    if not isinstance(bucket_name, str) or not bucket_name.strip():
        raise ValueError("El nombre del bucket no puede estar vacío.")

    if not isinstance(key, str) or not key.strip():
        raise ValueError("La clave del archivo (key) no puede estar vacía.")

    if not isinstance(data, pd.DataFrame):
        raise TypeError("El argumento 'data' debe ser un objeto pandas.DataFrame.")

    s3_client = None
    temp_path = None
    try:
        # Inicializar el cliente S3
        s3_client = boto3.client("s3")

        # --- 2. Preparación de los datos y guardado en archivo temporal ---
        buffer = StringIO()
        try:
            data.to_csv(buffer, index=False, sep=";")
        except Exception as e_csv:
            raise RuntimeError(
                f"Error al serializar el DataFrame a CSV: {e_csv}"
            ) from e_csv

        buffer.seek(0)

        # Salva el contenido en archivo temporal local (en /tmp o directorio de trabajo actual si /tmp no existe)
        temp_path = os.path.join("/tmp", key.replace("/", "_"))
        try:
            with open(temp_path, "w", encoding="utf-8") as f:
                f.write(buffer.getvalue())
        except (IOError, OSError) as e_file:
            raise RuntimeError(
                f"Error de E/S al crear o escribir en el archivo temporal local '{temp_path}': {e_file}"
            ) from e_file

        # --- 3. Multipart Upload a S3 ---
        # Configuración para transferencias grandes (Multipart Threshold y Chunk Size)
        # Nota: multipart_threshold de 5GB es muy alto, lo bajamos a 100MB como ejemplo común.
        # El valor original de 5GB para threshold parece redundante si chunksize es 100MB.
        config = TransferConfig(
            multipart_threshold=100 * 1024 * 1024, multipart_chunksize=100 * 1024 * 1024
        )

        s3_client.upload_file(temp_path, bucket_name, key, Config=config)

        print(f"Archivo guardado con éxito en S3: s3://{bucket_name}/{key}")

    except NoCredentialsError as e:
        raise RuntimeError(
            "No se encontraron credenciales de AWS. Configure AWS CLI o variables de entorno."
        ) from e
    except PartialCredentialsError as e:
        raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
    except ClientError as e:
        error_code = e.response.get("Error", {}).get("Code")
        if error_code == "AccessDenied":
            raise PermissionError(
                f"Acceso denegado para escribir en s3://{bucket_name}/{key}. Verifique permisos IAM."
            ) from e
        else:
            raise RuntimeError(
                f"Error específico de cliente S3 al subir objeto: {e.response['Error']['Message']}"
            ) from e
    except Exception as e:
        # Capturar cualquier otro error inesperado y relanzarlo como RuntimeError
        error_message = f"Ocurrió un error inesperado durante la subida multipart a s3://{bucket_name}/{key}: {str(e)}"
        print(f"ERROR: {error_message}")
        raise RuntimeError(error_message) from e

    finally:
        # --- 4. Limpieza: Asegurar que el archivo temporal se elimine siempre ---
        if temp_path and os.path.exists(temp_path):
            try:
                os.remove(temp_path)
                print(f"Archivo temporal '{temp_path}' eliminado.")
            except OSError as e_remove:
                print(
                    f"Advertencia: No se pudo eliminar el archivo temporal '{temp_path}': {e_remove}"
                )

def defined_filename_output(filename: str,regex_patterns: Optional[List[str]] = None,exclude: Optional[List[str]] = None,) -> str:
    """
    HPE: 013
    Descripción del Algoritmo:
    --------------------------
    1. **Sanitización**: Extrae el nombre base y elimina patrones de texto definidos en `exclude` (case-insensitive).
    2. **Casos Especiales (Prioridad Alta)**: Verifica si el nombre original completo coincide con alguna regla de negocio específica (`handle_special_cases`). Si hay coincidencia, retorna ese valor inmediatamente.
    3. **Normalización Estándar**: Si no es un caso especial, intenta normalizar el nombre sanitizado usando `normalize_filename`.
    4. **Fallback (Plan B)**: Si la normalización del nombre base falla, intenta normalizar usando el nombre + extensión.

    Args:
        filename (str): Ruta o nombre del archivo de entrada.
        regex_patterns (Optional[List[str]]): Lista de patrones Regex para validaciones adicionales.
        exclude (Optional[List[str]]): Lista de textos o patrones a eliminar del nombre del archivo antes de normalizar.

    Returns:
        str: El nombre de archivo final, normalizado y en minúsculas.

    USO: Se utiliza en HPE: 028.

    Raises:
        TypeError: Si los argumentos no cumplen con los tipos esperados.
        ValueError: Si la normalización falla en todos los intentos posibles.
        RuntimeError: Para cualquier error inesperado durante el procesamiento.
    """
    # --- 1. Validación de entradas ---
    if not isinstance(filename, str) or not filename.strip():
        raise TypeError("El argumento 'filename' debe ser una cadena no vacía.")

    if regex_patterns is not None and not isinstance(regex_patterns, list):
        raise TypeError(
            "El argumento 'regex_patterns' debe ser una lista de cadenas o None."
        )

    if exclude is not None and not isinstance(exclude, list):
        raise TypeError("El argumento 'exclude' debe ser una lista de strings o None.")

    # --- 2. Preparación del nombre base y exclusiones ---
    try:
        base, ext = os.path.splitext(os.path.basename(filename.strip()))
        base = base.strip()
        adjusted_base = base

        if exclude:
            for exclusion_pattern in exclude:
                adjusted_base = re.sub(
                    re.escape(exclusion_pattern), "", adjusted_base, flags=re.IGNORECASE
                )

        # --- 3. Normalización ---
        # 3.1 Intentar detectar casos especiales con el nombre COMPLETO (original)
        try:
            special_name = handle_special_cases(base + ext)
            if special_name:
                normalized_special = special_name.lower()
                print(f"[INFO] Caso especial detectado: '{normalized_special}'")
                return normalized_special
        except ValueError as e:
            # Errores críticos dentro de casos especiales
            print(f"[ERROR CRÍTICO] Fallo en validación de caso especial: {e}")
            raise e

        # 3.2 Intentar normalización estándar
        try:
            output_name = normalize_filename(adjusted_base)
        except ValueError:
            if ext:
                full_name = adjusted_base + ext
                output_name = normalize_filename(full_name)
            else:
                raise
        
        print(f"Nombre de archivo que llega a las transient-zone: '{output_name}'")

        return output_name.lower()

    except Exception as e:
        if isinstance(e, ValueError):
            raise e
        error_message = (
            f"Ocurrió un error inesperado al procesar '{filename}': {str(e)}"
        )
        raise RuntimeError(error_message) from e

def move_to_backup(bucket_name: str, source_key: str, backup_key: str):
    """
    HPE: 015
    Descripción: Mueve un archivo en S3 a la carpeta de backup (usando copy y delete).
    Args:
        bucket_name (str): Nombre del bucket de S3.
        source_key (str): Clave del archivo original a mover.
        backup_key (str): Clave de destino para la copia de backup.
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Lanza excepciones específicas (FileNotFoundError, PermissionError, RuntimeError).
    """

    if not isinstance(bucket_name, str) or not bucket_name.strip():
        raise ValueError("El nombre del bucket no puede estar vacío.")
    if not isinstance(source_key, str) or not source_key.strip():
        raise ValueError(
            "La clave del archivo de origen (source_key) no puede estar vacía."
        )
    if not isinstance(backup_key, str) or not backup_key.strip():
        raise ValueError(
            "La clave del archivo de destino (backup_key) no puede estar vacía."
        )
    if source_key == backup_key:
        raise ValueError("La clave de origen y la de destino no pueden ser idénticas.")

    s3_client = None
    try:
        # Inicializar el cliente S3
        s3_client = boto3.client("s3")

        # --- 2. Operación de copia ---
        # Verificar si el archivo de origen existe antes de intentar la copia
        try:
            s3_client.head_object(Bucket=bucket_name, Key=source_key)
        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchKey":
                raise FileNotFoundError(
                    f"El archivo de origen no existe: s3://{bucket_name}/{source_key}"
                ) from e
            else:
                raise RuntimeError(
                    f"Error al verificar el archivo de origen: {e.response['Error']['Message']}"
                ) from e

        # Realizar la copia
        s3_client.copy_object(
            Bucket=bucket_name,
            CopySource={"Bucket": bucket_name, "Key": source_key},
            Key=backup_key,
        )
        print(f"Archivo copiado a backup: s3://{bucket_name}/{backup_key}")

        # --- 3. Operación de eliminación del origen ---
        s3_client.delete_object(Bucket=bucket_name, Key=source_key)
        print(f"Archivo original eliminado: s3://{bucket_name}/{source_key}")

    except NoCredentialsError as e:
        raise RuntimeError(
            "No se encontraron credenciales de AWS. Configure AWS CLI o variables de entorno."
        ) from e
    except PartialCredentialsError as e:
        raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
    except ClientError as e:
        # Captura errores específicos de S3 durante la copia/eliminación
        error_code = e.response.get("Error", {}).get("Code")
        if error_code == "AccessDenied":
            raise PermissionError(
                f"Acceso denegado para operar en s3://{bucket_name}. Verifique permisos IAM."
            ) from e
        else:
            # Si la copia funcionó pero la eliminación falló, la lógica se vuelve compleja.
            # Aquí asumimos que cualquier ClientError es un fallo que debe abortar la función.
            raise RuntimeError(
                f"Error específico de cliente S3: {e.response['Error']['Message']}"
            ) from e
    except Exception as e:
        # Capturar cualquier otro error inesperado y relanzarlo como RuntimeError
        error_message = (
            f"Ocurrió un error inesperado al mover el archivo a backup: {str(e)}"
        )
        print(f"ERROR: {error_message}")
        raise RuntimeError(error_message) from e


def move_largefile_to_backup(bucket_name: str, source_key: str, backup_key: str):
    """
    HPE: 016
    Descripción: Mueve archivos grandes en S3 a la carpeta de backup usando multipart copy.
    Args:
        bucket_name (str): Nombre del bucket de S3.
        source_key (str): Clave del archivo original a mover.
        backup_key (str): Clave de destino para la copia de backup.
    Manejo de errores: Lanza excepciones específicas (FileNotFoundError, PermissionError, RuntimeError).
    """

    # --- 1. Validación de entradas ---
    if not isinstance(bucket_name, str) or not bucket_name.strip():
        raise ValueError("El nombre del bucket no puede estar vacío.")
    if not isinstance(source_key, str) or not source_key.strip():
        raise ValueError(
            "La clave del archivo de origen (source_key) no puede estar vacía."
        )
    if not isinstance(backup_key, str) or not backup_key.strip():
        raise ValueError(
            "La clave del archivo de destino (backup_key) no puede estar vacía."
        )
    if source_key == backup_key:
        raise ValueError("La clave de origen y la de destino no pueden ser idénticas.")

    s3_client = None
    upload_id = None
    try:
        # Inicializar el cliente S3
        s3_client = boto3.client("s3")

        # --- 2. Verificar existencia del archivo de origen y obtener tamaño ---
        try:
            head = s3_client.head_object(Bucket=bucket_name, Key=source_key)
            size_bytes = head["ContentLength"]
        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchKey":
                raise FileNotFoundError(
                    f"El archivo de origen no existe: s3://{bucket_name}/{source_key}"
                ) from e
            else:
                raise RuntimeError(
                    f"Error al verificar el archivo de origen: {e.response['Error']['Message']}"
                ) from e

        # --- 3. Configuración de la copia multiparte ---
        part_size = 100 * 1024 * 1024  # Tamaño de chunk de 100 MB
        part_count = (size_bytes + part_size - 1) // part_size

        # Iniciar la carga multiparte (MPU)
        mpu = s3_client.create_multipart_upload(Bucket=bucket_name, Key=backup_key)
        upload_id = mpu["UploadId"]
        parts = []

        # --- 4. Iterar y copiar partes ---
        for i in range(part_count):
            start = i * part_size
            end = min(start + part_size - 1, size_bytes - 1)

            part = s3_client.upload_part_copy(
                Bucket=bucket_name,
                Key=backup_key,
                CopySource={"Bucket": bucket_name, "Key": source_key},
                CopySourceRange=f"bytes={start}-{end}",
                UploadId=upload_id,
                PartNumber=i + 1,
            )
            parts.append({"ETag": part["CopyPartResult"]["ETag"], "PartNumber": i + 1})

        # --- 5. Completar MPU y eliminar origen ---
        s3_client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=backup_key,
            UploadId=upload_id,
            MultipartUpload={"Parts": parts},
        )

        print(f"Archivo copiado a backup: s3://{bucket_name}/{backup_key}")

        s3_client.delete_object(Bucket=bucket_name, Key=source_key)
        print(f"Archivo original eliminado: s3://{bucket_name}/{source_key}")

    except NoCredentialsError as e:
        raise RuntimeError(
            "No se encontraron credenciales de AWS. Configure AWS CLI o variables de entorno."
        ) from e
    except PartialCredentialsError as e:
        raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
    except ClientError as e:
        # Captura errores específicos de S3 durante la copia/eliminación
        error_code = e.response.get("Error", {}).get("Code")
        if error_code == "AccessDenied":
            raise PermissionError(
                f"Acceso denegado para operar en s3://{bucket_name}. Verifique permisos IAM."
            ) from e
        else:
            # Si el error ocurrió después de create_multipart_upload, debemos abortar la carga.
            if upload_id:
                s3_client.abort_multipart_upload(
                    Bucket=bucket_name, Key=backup_key, UploadId=upload_id
                )
                print(
                    f"Carga multiparte abortada (UploadId: {upload_id}) debido a un error de cliente."
                )
            raise RuntimeError(
                f"Error específico de cliente S3: {e.response['Error']['Message']}"
            ) from e
    except Exception as e:
        # Capturar cualquier otro error inesperado y relanzarlo como RuntimeError
        error_message = (
            f"Ocurrió un error inesperado al mover el archivo a backup: {str(e)}"
        )
        print(f"ERROR: {error_message}")

        # Asegurar aborto si la MPU se inició pero falló antes de completarse
        if upload_id:
            s3_client.abort_multipart_upload(
                Bucket=bucket_name, Key=backup_key, UploadId=upload_id
            )
            print(
                f"Carga multiparte abortada (UploadId: {upload_id}) debido a un error inesperado."
            )

        raise RuntimeError(error_message) from e


def clear_s3_directory(bucket: str, prefix: str):
    """
    HPE: 017
    Descripción: Elimina todos los objetos bajo un prefijo específico en S3.
    Args:
        bucket (str): Nombre del bucket de S3.
        prefix (str): Prefijo (directorio virtual) cuyos contenidos se eliminarán.
    Manejo de errores: Lanza excepciones específicas (PermissionError, RuntimeError, etc.).
    """

    if not isinstance(bucket, str) or not bucket.strip():
        raise ValueError("El nombre del bucket no puede estar vacío.")
    if not isinstance(prefix, str):
        # El prefijo puede estar vacío si se pretende vaciar todo el bucket
        prefix = prefix.strip()

    s3_client = None
    try:
        # Inicializar el cliente S3
        s3_client = boto3.client("s3")

        paginator = s3_client.get_paginator("list_objects_v2")
        pages = paginator.paginate(Bucket=bucket, Prefix=prefix)

        # Usar el paginador para manejar eficientemente buckets con muchos objetos (más de 1000)
        delete_keys = []
        for page in pages:
            if "Contents" in page:
                for obj in page["Contents"]:
                    delete_keys.append({"Key": obj["Key"]})

        if delete_keys:
            # La API delete_objects puede eliminar hasta 1000 objetos a la vez
            s3_client.delete_objects(
                Bucket=bucket, Delete={"Objects": delete_keys, "Quiet": True}
            )
            print(
                f"Total de {len(delete_keys)} objetos eliminados bajo el prefijo: s3://{bucket}/{prefix}"
            )

        print(f"# Limpieza completa del directorio: s3://{bucket}/{prefix}...OK")

    except NoCredentialsError as e:
        raise RuntimeError(
            "No se encontraron credenciales de AWS. Configure AWS CLI o variables de entorno."
        ) from e
    except PartialCredentialsError as e:
        raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
    except ClientError as e:
        # Captura errores específicos de S3 durante la listado o eliminación
        error_code = e.response.get("Error", {}).get("Code")
        if error_code == "AccessDenied":
            raise PermissionError(
                f"Acceso denegado para operar en s3://{bucket}. Verifique permisos IAM."
            ) from e
        elif error_code == "NoSuchBucket":
            raise FileNotFoundError(
                f"El bucket S3 especificado no existe: '{bucket}'"
            ) from e
        else:
            raise RuntimeError(
                f"Error específico de cliente S3: {e.response['Error']['Message']}"
            ) from e
    except Exception as e:
        # Capturar cualquier otro error inesperado y relanzarlo como RuntimeError
        error_message = f"Ocurrió un error inesperado al limpiar el prefijo s3://{bucket}/{prefix}: {str(e)}"
        print(f"ERROR: {error_message}")
        raise RuntimeError(error_message) from e


def save_statistics_initial(
    bucket_name: str,
    path_local: str,
    filename_path_local: str,
    extension_file_source: str,
    validated_files_source: int,
    total_lines: int,
    file_creation_date: str,
    file_creation_time: str,
    modification_date: str,
    modification_time: str,
    path_s3: str,
    folder_s3: str,
    processing_start: str,
    creation_date_full: str,
    partition_date: str,
    fecha_ref: str,
    table_name: str,
):
    """
    HPE: 018
    Descripción: Guarda estadísticas iniciales del procesamiento en S3.
    Args:
        bucket_name (str): Nombre del bucket de S3.
        path_local (str): Ruta local.
        filename_path_local (str): Nombre del archivo local.
        extension_file_source (str): Extensión del archivo original.
        validated_files_source (int): Número de archivos validados.
        total_lines (int): Total de líneas en el archivo.
        file_creation_date (str): Fecha de creación del archivo.
        file_creation_time (str): Hora de creación del archivo.
        modification_date (str): Fecha de modificación.
        modification_time (str): Hora de modificación.
        path_s3 (str): Ruta en S3.
        folder_s3 (str): Carpeta en S3.
        processing_start (str): Timestamp de inicio.
        creation_date_full (str): Fecha completa de creación.
        partition_date (str): Fecha de partición.
        fecha_ref (str): Fecha de referencia.
        table_name (str): Nombre de la tabla.
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Lanza excepciones específicas (PermissionError, RuntimeError, etc.).
    """
    for param_name, param_value in [
        ("bucket_name", bucket_name),
        ("path_local", path_local),
        ("filename_path_local", filename_path_local),
        ("extension_file_source", extension_file_source),
        ("file_creation_date", file_creation_date),
        ("file_creation_time", file_creation_time),
        ("modification_date", modification_date),
        ("modification_time", modification_time),
        ("path_s3", path_s3),
        ("folder_s3", folder_s3),
        ("processing_start", processing_start),
        ("creation_date_full", creation_date_full),
        ("partition_date", partition_date),
        ("fecha_ref", fecha_ref),
        ("table_name", table_name),
    ]:

        if not isinstance(param_value, str) or not param_value.strip():
            raise ValueError(
                f"El parámetro '{param_name}' no puede ser una cadena vacía o nula."
            )

    # Validaciones de Enteros positivos
    for param_name, param_value in [
        ("validated_files_source", validated_files_source),
        ("total_lines", total_lines),
    ]:
        if not isinstance(param_value, int) or param_value < 0:
            raise TypeError(
                f"El parámetro '{param_name}' debe ser un entero positivo o cero."
            )

    s3_client = None
    stats_csv_key = "tracking/tracking_start.csv"

    try:
        s3_client = boto3.client("s3")

        # --- 2. Limpieza del archivo de tracking anterior (operación opcional/preventiva) ---
        try:
            s3_client.delete_object(Bucket=bucket_name, Key=stats_csv_key)
            print(
                f"# Limpieza del archivo existente: s3://{bucket_name}/{stats_csv_key}...OK"
            )
        except ClientError as e:
            if e.response["Error"]["Code"] != "NoSuchKey":
                print(
                    f"Advertencia (no fatal): Error al intentar eliminar s3://{bucket_name}/{stats_csv_key}: {e}"
                )
        except Exception as e:
            print(f"Advertencia (no fatal): Error inesperado durante la limpieza: {e}")

        # --- 3. Preparación de los datos (Crear nuevo registro de estadísticas) ---
        print(f"Tabela a ser cargada: {table_name}")
        # Los datos ya están validados, se pueden usar directamente
        new_stats = {
            "path_local": path_local,
            "filename_path_local": filename_path_local,
            "extension_file_source": extension_file_source,
            "validated_files_source": validated_files_source,
            "total_lines": total_lines,
            "file_creation_date": file_creation_date,
            "file_creation_time": file_creation_time,
            "modification_date": modification_date,
            "modification_time": modification_time,
            "path_s3": bucket_name,
            "folder_s3": folder_s3,
            "processing_start": processing_start,
            "creation_date_full": creation_date_full,
            "partition_date": partition_date,
            "fecha_ref": fecha_ref,
            "table_name": table_name,
        }

        # --- 4. Lectura del archivo existente y concatenación (bloque try/except específico) ---
        try:
            response = s3_client.get_object(Bucket=bucket_name, Key=stats_csv_key)
            existing_stats = pd.read_csv(
                StringIO(response["Body"].read().decode("utf-8")), sep=";"
            )
            print("Archivo de estadísticas existente leído con éxito.")
        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchKey":
                existing_stats = pd.DataFrame()
                print(
                    "El archivo de estadísticas no existe, creando un nuevo DataFrame vacío."
                )
            else:
                raise
        except Exception as e:
            raise RuntimeError(
                f"Error al leer o parsear el archivo CSV de estadísticas existente s3://{bucket_name}/{stats_csv_key}: {e}"
            ) from e

        # Adicionar nueva línea a las estadísticas existentes y preparar buffer
        new_stats_df = pd.DataFrame([new_stats])
        stats_df = pd.concat([existing_stats, new_stats_df], ignore_index=True)

        buffer = StringIO()
        stats_df.to_csv(buffer, sep=";", index=False)
        buffer.seek(0)
        csv_output = buffer.getvalue()

        # --- 5. Guardar estadísticas actualizadas en S3 (operación crítica) ---
        s3_client.put_object(Bucket=bucket_name, Key=stats_csv_key, Body=csv_output)
        print(
            f"Estatísticas actualizadas guardadas en S3: s3://{bucket_name}/{stats_csv_key}"
        )

    except NoCredentialsError as e:
        raise RuntimeError(
            "No se encontraron credenciales de AWS. Configure AWS CLI o variables de entorno."
        ) from e
    except PartialCredentialsError as e:
        raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
    except ClientError as e:
        error_code = e.response.get("Error", {}).get("Code")
        if error_code == "AccessDenied":
            raise PermissionError(
                f"Acceso denegado para operar en s3://{bucket_name}. Verifique permisos IAM."
            ) from e
        else:
            raise RuntimeError(
                f"Error específico de cliente S3: {e.response['Error']['Message']}"
            ) from e
    except Exception as e:
        # Capturar cualquier otro error inesperado y relanzarlo como RuntimeError
        error_message = f"Ocurrió un error inesperado al guardar las estadísticas iniciales en S3: {str(e)}"
        print(f"ERROR: {error_message}")
        raise RuntimeError(error_message) from e


def save_statistics_final(
    bucket_name: str,
    path_local: str,
    filename_path_local: str,
    filename_s3: str,
    extension_file_target: str,
    processing_end: str,
    processing_start: str,
):
    """
    HPE: 019
    Descripción: Guarda estadísticas finales del procesamiento en S3.
    Args:
        bucket_name (str): Nombre del bucket de S3.
        path_local (str): Ruta local de origen.
        filename_path_local (str): Nombre del archivo local de origen.
        filename_s3 (str): Nombre del archivo en S3 de destino.
        extension_file_target (str): Extensión del archivo de destino.
        processing_end (str): Timestamp de finalización del procesamiento (YYYY-MM-DD HH:MM:SS).
        processing_start (str): Timestamp de inicio del procesamiento (YYYY-MM-DD HH:MM:SS).
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Lanza excepciones específicas (TypeError, ValueError, PermissionError, RuntimeError).
    """
    # --- 1. Validación de TODOS los parámetros de entrada ---
    for param_name, param_value in [
        ("bucket_name", bucket_name),
        ("path_local", path_local),
        ("filename_path_local", filename_path_local),
        ("filename_s3", filename_s3),
        ("extension_file_target", extension_file_target),
        ("processing_end", processing_end),
        ("processing_start", processing_start),
    ]:
        if not isinstance(param_value, str) or not param_value.strip():
            raise ValueError(
                f"El parámetro '{param_name}' no puede ser una cadena vacía o nula."
            )

    s3_client = None
    stats_csv_path = "tracking/tracking_end.csv"

    try:
        s3_client = boto3.client("s3")

        # --- 2. Limpieza del archivo de tracking anterior (operación opcional/preventiva) ---
        try:
            s3_client.delete_object(Bucket=bucket_name, Key=stats_csv_path)
            print(
                f"# Limpieza del archivo existente: s3://{bucket_name}/{stats_csv_path}...OK"
            )
        except ClientError as e:
            if e.response["Error"]["Code"] != "NoSuchKey":
                print(
                    f"Advertencia (no fatal): Error al intentar eliminar s3://{bucket_name}/{stats_csv_path}: {e}"
                )
        except Exception as e:
            print(f"Advertencia (no fatal): Error inesperado durante la limpieza: {e}")

        # --- 3. Cálculo de tiempos y parsing de nombre de archivo ---
        try:
            # Convertir timestamps a datetime objects
            start_datetime = datetime.strptime(processing_start, "%Y-%m-%d %H:%M:%S")
            end_datetime = datetime.strptime(processing_end, "%Y-%m-%d %H:%M:%S")
            print(f"start_datetime execution: {start_datetime}")
            print(f"end_datetime execution: {end_datetime}")

            # Calcular la diferencia de tiempo y formatear
            time_difference = end_datetime - start_datetime
            time_execution = str(time_difference)
            print(f"Tiempo invertido por el proceso: {time_execution}")
        except ValueError as e:
            raise ValueError(
                f"Error al parsear las fechas/tiempos de procesamiento: {e}"
            ) from e

        try:
            # Llamada a la función parse_filename (debe estar definida globalmente)
            print(f"Procesando el archivo: {filename_s3}")
            # Asumiendo que parse_filename retorna (name, fecha_ref, partition_file, ext)
            name, fecha_ref, partition_file, ext = parse_filename(filename_s3)
            print(f"El nombre del archivo es: {name}, Partición: {partition_file}")
        except Exception as e:
            raise RuntimeError(
                f"Fallo al ejecutar parse_filename para '{filename_s3}': {e}"
            ) from e

        # --- 4. Crear nuevo registro de estadísticas ---
        new_stats = {
            "path_local": path_local,
            "filename_path_local": filename_path_local,
            "filename_s3": filename_s3,
            "extension_file_target": extension_file_target,
            "processing_end": processing_end,
            "status": "PROCESSADO",
            "time_execution": time_execution,
            "name": name,
            "partition_file": partition_file,
        }

        # --- 5. Lectura del archivo existente y concatenación ---
        try:
            try:
                response = s3_client.get_object(Bucket=bucket_name, Key=stats_csv_path)
                existing_stats = pd.read_csv(
                    StringIO(response["Body"].read().decode("utf-8")), sep=";"
                )
            except ClientError as e:
                if e.response["Error"]["Code"] == "NoSuchKey":
                    existing_stats = pd.DataFrame()
                else:
                    raise
            except Exception as e:
                raise RuntimeError(
                    f"Error al leer o parsear el archivo CSV de estadísticas existente s3://{bucket_name}/{stats_csv_path}: {e}"
                ) from e

            # Adicionar nueva línea a las estadísticas existentes y preparar buffer
            new_stats_df = pd.DataFrame([new_stats])
            stats_df = pd.concat([existing_stats, new_stats_df], ignore_index=True)
            stats_df = stats_df.fillna("")  # Reemplazar NaNs por cadenas vacías

            buffer = StringIO()
            stats_df.to_csv(buffer, sep=";", index=False, na_rep="")
            buffer.seek(0)
            csv_output = buffer.getvalue()

            # --- 6. Guardar estadísticas actualizadas en S3 (operación crítica) ---
            s3_client.put_object(
                Bucket=bucket_name, Key=stats_csv_path, Body=csv_output
            )
            print(
                f"Estatísticas actualizadas guardadas en S3: s3://{bucket_name}/{stats_csv_path}"
            )

        except NoCredentialsError as e:
            raise RuntimeError("No se encontraron credenciales de AWS.") from e
        except PartialCredentialsError as e:
            raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code")
            if error_code == "AccessDenied":
                raise PermissionError(
                    f"Acceso denegado para operar en s3://{bucket_name}. Verifique permisos IAM."
                ) from e
            else:
                raise RuntimeError(
                    f"Error específico de cliente S3: {e.response['Error']['Message']}"
                ) from e

    except Exception as e:
        # Capturar cualquier otro error inesperado y relanzarlo como RuntimeError
        error_message = f"Ocurrió un error inesperado al guardar las estadísticas finales en S3: {str(e)}"
        print(f"ERROR: {error_message}")
        raise RuntimeError(error_message) from e


def generate_tracking_results(bucket_name: str):
    """
    HPE: 020
    Descripción: Genera el archivo consolidado de resultados de tracking en S3.
        Realiza un join entre los archivos tracking_start.csv y tracking_end.csv y genera
        tracking_results.csv particionado por día, realizando un append si ya existe el dato.
    Args:
        bucket_name (str): Nombre del bucket de S3.
    USO: Se utiliza en HPE: 028.
    Manejo de errores: Lanza excepciones específicas (ValueError, FileNotFoundError, RuntimeError).
    """
    if not isinstance(bucket_name, str) or not bucket_name.strip():
        raise ValueError("El nombre del bucket no puede estar vacío.")

    s3_client = None
    try:
        s3_client = boto3.client("s3")

        # Obtiene la fecha actual para particionamiento
        current_date = datetime.now()
        partition_path = current_date.strftime("airflow_envios/year=%Y/month=%m/day=%d")
        output_key = f"{partition_path}/tracking_results.csv"
        print(f"Ruta de salida definida: s3://{bucket_name}/{output_key}")

        # --- 2. Lectura y preparación de datos ---
        try:
            # Leer tracking_start.csv
            response_start = s3_client.get_object(
                Bucket=bucket_name, Key="tracking/tracking_start.csv"
            )
            df_start = pd.read_csv(
                StringIO(response_start["Body"].read().decode("utf-8")), sep=";"
            )
            print("Leído tracking_start.csv")

            # Leer tracking_end.csv
            response_end = s3_client.get_object(
                Bucket=bucket_name, Key="tracking/tracking_end.csv"
            )
            df_end = pd.read_csv(
                StringIO(response_end["Body"].read().decode("utf-8")), sep=";"
            )
            print("Leído tracking_end.csv")

        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code")
            if error_code == "NoSuchKey":
                raise FileNotFoundError(
                    f"Falta un archivo de tracking requerido (start o end) en s3://{bucket_name}/tracking/"
                ) from e
            else:
                raise RuntimeError(
                    f"Error de S3 al leer archivos de tracking: {e.response['Error']['Message']}"
                ) from e
        except Exception as e:
            raise RuntimeError(
                f"Error al leer o parsear archivos CSV de tracking: {str(e)}"
            ) from e

        # --- 3. Operaciones con Pandas (Join y Reindexado) ---
        try:
            # Prepara la nueva columna 'filename_s3' en el df_start para compoñer el JOIN
            df_start["filename_s3"] = df_start["folder_s3"].apply(
                lambda x: x.split("/")[-1] if isinstance(x, str) else x
            )

            # Realiza el join de los dataframes
            df_results = pd.merge(
                df_start,
                df_end,
                on=["path_local", "filename_path_local", "filename_s3"],
                how="inner",
            )

            if df_results.empty:
                print(
                    "Advertencia: El JOIN resultó en un DataFrame vacío. No se generarán resultados de tracking."
                )
                return  # Salir de la función si no hay datos para guardar

            # Añade columna table_name si no existe
            if "table_name" not in df_results.columns:
                df_results["table_name"] = ""

            # Define y aplica el orden de columnas
            columns_order = [
                "table_name",
                "path_local",
                "filename_path_local",
                "extension_file_source",
                "validated_files_source",
                "total_lines",
                "file_creation_date",
                "file_creation_time",
                "modification_date",
                "modification_time",
                "path_s3",
                "folder_s3",
                "filename_s3",
                "extension_file_target",
                "processing_start",
                "processing_end",
                "time_execution",
                "status",
                "partition_date",
                "fecha_ref",
                "name",
                "partition_file",
            ]
            df_results = df_results.reindex(columns=columns_order).fillna("")

        except Exception as e:
            raise RuntimeError(
                f"Error en las operaciones de Pandas (merge/reindex/fillna): {str(e)}"
            ) from e

        # --- 4. Carga de archivo existente y concatenación (Append logic) ---
        try:
            # Intenta leer el archivo de resultados existente en la partición actual
            response_existing = s3_client.get_object(Bucket=bucket_name, Key=output_key)
            df_existing = pd.read_csv(
                StringIO(response_existing["Body"].read().decode("utf-8")),
                sep=";",
                dtype=str,
            )
            print("Archivo de resultados existente encontrado. Concatenando.")

            # Concatena evitando duplicidades
            df_final = pd.concat([df_existing, df_results]).drop_duplicates(
                ignore_index=True
            )

        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchKey":
                print("El archivo de resultados no existe para hoy, creando uno nuevo.")
                df_final = df_results  # Si no existe, usa solo el nuevo dataframe
            else:
                raise  # Relanzar otros errores de S3
        except Exception as e:
            raise RuntimeError(
                f"Error al procesar el archivo de resultados existente para append: {str(e)}"
            ) from e

        # --- 5. Guardar el dataframe final en S3 ---
        try:
            # Garantiza que todas las columnas sean strings antes de guardar
            df_final = df_final.astype(str)

            buffer = StringIO()
            df_final.to_csv(buffer, sep=";", index=False)
            buffer.seek(0)

            s3_client.put_object(
                Bucket=bucket_name, Key=output_key, Body=buffer.getvalue()
            )
            print(f"Archivo actualizado con éxito: s3://{bucket_name}/{output_key}")

        except NoCredentialsError as e:
            raise RuntimeError("No se encontraron credenciales de AWS.") from e
        except PartialCredentialsError as e:
            raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code")
            if error_code == "AccessDenied":
                raise PermissionError(
                    f"Acceso denegado para escribir en s3://{bucket_name}/{output_key}. Verifique permisos IAM."
                ) from e
            else:
                raise RuntimeError(
                    f"Error específico de cliente S3 al guardar resultados: {e.response['Error']['Message']}"
                ) from e

    except Exception as e:
        # Captura cualquier excepción no manejada anteriormente, loggea y relanza como error genérico
        error_message = f"Ocurrió un error grave al generar el archivo de resultados de tracking: {str(e)}"
        print(f"ERROR CRÍTICO: {error_message}")
        raise RuntimeError(error_message) from e


def generate_tracking_results_errors(
    bucket_name: str,
    table_name: str,
    path_s3: str,
    filename_s3: str,
    processing_start: str,
    processing_end: str,
    time_execution: str,
    type_error: str,
    description_error: str,
):
    """
    HPE: 021
    Descripción: Genera el archivo de tracking de errores en S3.
    Args:
        bucket_name (str): Nombre del bucket de S3.
        table_name (str): Nombre de la tabla asociada al error.
        path_s3 (str): Ruta S3 donde ocurrió el error.
        filename_s3 (str): Nombre del archivo S3 asociado.
        processing_start (str): Timestamp de inicio.
        processing_end (str): Timestamp de fin.
        time_execution (str): Tiempo de ejecución.
        type_error (str): Tipo de error.
        description_error (str): Descripción detallada del error.
    USO: No utilizada.
    Manejo de errores: Lanza excepciones específicas (ValueError, FileNotFoundError, RuntimeError).
    """

    # --- 1. Validación de entradas ---
    for param_name, param_value in [
        ("bucket_name", bucket_name),
        ("table_name", table_name),
        ("path_s3", path_s3),
        ("filename_s3", filename_s3),
        ("processing_start", processing_start),
        ("processing_end", processing_end),
        ("time_execution", time_execution),
        ("type_error", type_error),
        ("description_error", description_error),
    ]:
        if not isinstance(param_value, str) or not param_value.strip():
            raise ValueError(
                f"El parámetro '{param_name}' no puede ser una cadena vacía o nula."
            )

    s3_client = None
    try:
        s3_client = boto3.client("s3")

        # --- 2. Preparación de datos y ruta de salida ---
        new_stats_errors = {
            "table_name": table_name,
            "path_s3": path_s3,
            "filename_s3": filename_s3,
            "processing_start": processing_start,
            "processing_end": processing_end,
            "time_execution": time_execution,
            "type_error": type_error,
            "description_error": description_error,
        }

        # Obtiene la fecha actual para particionamiento de la ruta de errores
        current_date = datetime.now()
        partition_path = current_date.strftime(
            "airflow_envios_errors/year=%Y/month=%m/day=%d"
        )
        output_key = f"{partition_path}/tracking_results_errors.csv"
        print(f"Ruta de salida de errores definida: s3://{bucket_name}/{output_key}")

        # --- 3. Lectura de archivo existente y concatenación ---
        df_final = pd.DataFrame()
        try:
            # Verificar si el archivo ya existe en el S3
            response_existing = s3_client.get_object(Bucket=bucket_name, Key=output_key)
            # Aseguramos dtype=str para evitar problemas de inferencia de tipos al concatenar
            df_existing = pd.read_csv(
                StringIO(response_existing["Body"].read().decode("utf-8")),
                sep=";",
                dtype=str,
            )
            print("Archivo de errores existente encontrado. Concatenando.")

            # Convertir el nuevo registro en DataFrame antes de concatenar
            df_new_error = pd.DataFrame([new_stats_errors])
            # Concatena evitando duplicidades
            df_final = pd.concat([df_existing, df_new_error]).drop_duplicates(
                ignore_index=True
            )

        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchKey":
                print("El archivo de errores no existe para hoy, creando uno nuevo.")
                # Si no existe, usa solo el nuevo registro (como DataFrame)
                df_final = pd.DataFrame([new_stats_errors])
            else:
                raise  # Relanzar otros errores de S3
        except Exception as e:
            raise RuntimeError(
                f"Error al procesar el archivo de errores existente para append: {str(e)}"
            ) from e

        # --- 4. Guardar el dataframe final en S3 ---
        try:
            # Garantiza que todas las columnas sean strings antes de guardar
            df_final = df_final.astype(str)

            buffer = StringIO()
            df_final.to_csv(buffer, sep=";", index=False)
            buffer.seek(0)
            csv_output = buffer.getvalue()

            s3_client.put_object(Bucket=bucket_name, Key=output_key, Body=csv_output)
            print(
                f"Archivo de errores guardado con éxito: s3://{bucket_name}/{output_key}"
            )

        except NoCredentialsError as e:
            raise RuntimeError("No se encontraron credenciales de AWS.") from e
        except PartialCredentialsError as e:
            raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code")
            if error_code == "AccessDenied":
                raise PermissionError(
                    f"Acceso denegado para escribir en s3://{bucket_name}/{output_key}. Verifique permisos IAM."
                ) from e
            else:
                raise RuntimeError(
                    f"Error específico de cliente S3 al guardar errores: {e.response['Error']['Message']}"
                ) from e

    except Exception as e:
        # Captura cualquier excepción no manejada anteriormente, loggea y relanza como error genérico
        error_message = f"Ocurrió un error grave al generar el archivo de tracking de errores: {str(e)}"
        print(f"ERROR CRÍTICO: {error_message}")
        raise RuntimeError(error_message) from e


def publish_message_to_sns(subject: str, message: str):
    """
    HPE: 022
    Descripción: Publica un mensaje en un tópico SNS para notificación.
    Args:
        subject (str): El asunto del mensaje SNS.
        message (str): El cuerpo del mensaje SNS.
    Manejo de errores: Lanza excepciones específicas (ValueError, PermissionError, RuntimeError).
    """

    # --- 1. Validación de entradas ---
    if not isinstance(subject, str) or not subject.strip():
        raise ValueError("El parámetro 'subject' no puede ser una cadena vacía o nula.")
    if not isinstance(message, str) or not message.strip():
        raise ValueError("El parámetro 'message' no puede ser una cadena vacía o nula.")

    # Validaciones adicionales para variables globales (siempre buena práctica)
    if not AWS_REGION or not SNS_TOPIC_ARN:
        raise RuntimeError(
            "Variables de entorno AWS_REGION o SNS_TOPIC_ARN no configuradas."
        )

    sns_client = None
    try:
        sns_client = boto3.client("sns", region_name=AWS_REGION)

        response = sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject,
            Message=message,
        )
        print(f"Mensaje enviado con éxito! MessageId: {response['MessageId']}")

    except NoCredentialsError as e:
        raise RuntimeError(
            "No se encontraron credenciales de AWS. Configure AWS CLI o variables de entorno."
        ) from e
    except PartialCredentialsError as e:
        raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
    except ClientError as e:
        # Captura errores específicos de SNS (ej. Tópico no encontrado, permisos)
        error_code = e.response.get("Error", {}).get("Code")
        if error_code == "NotFound" or error_code == "InvalidParameter":
            raise ValueError(
                f"El Tópico SNS especificado ({SNS_TOPIC_ARN}) no es válido o no existe: {e.response['Error']['Message']}"
            ) from e
        elif error_code == "AccessDenied" or error_code == "AuthorizationError":
            raise PermissionError(
                f"Acceso denegado para publicar en el Tópico SNS. Verifique permisos IAM."
            ) from e
        else:
            raise RuntimeError(
                f"Error específico de cliente SNS: {e.response['Error']['Message']}"
            ) from e
    except Exception as e:
        # Capturar cualquier otro error inesperado y relanzarlo como RuntimeError
        error_message = f"Ocurrió un error inesperado al publicar mensaje SNS: {str(e)}"
        print(f"ERROR: {error_message}")
        raise RuntimeError(error_message) from e


def send_mail_exception(
    file_name: str, process_name: str, error_type: str, additional_info: str
):
    """
    HPE: 023
    Descripción: Envía un correo de excepción vía SNS con detalles del error.
    Args:
        file_name (str): Nombre del archivo involucrado.
        process_name (str): Nombre del proceso que falló.
        error_type (str): Tipo de excepción ocurrida.
        additional_info (str): Información adicional o mensaje de error.
    Manejo de errores: Lanza excepciones si los parámetros de entrada son inválidos o si falla la publicación SNS.
    """

    # --- 1. Validación de entradas ---
    for param_name, param_value in [
        ("file_name", file_name),
        ("process_name", process_name),
        ("error_type", error_type),
        ("additional_info", additional_info),
    ]:

        if not isinstance(param_value, str) or not param_value.strip():
            if param_name != "additional_info" or not param_value.strip():
                raise ValueError(
                    f"El parámetro '{param_name}' no puede ser una cadena vacía o nula."
                )

    # --- 2. Preparación del mensaje (usando HTML básico para estética) ---
    message_html = f"""
    <html>
    <head>
        <style>
            .container {{ font-family: sans-serif; padding: 20px; border: 1px solid #ddd; border-radius: 5px; }}
            .header {{ font-size: 20px; font-weight: bold; color: #D9534F; margin-bottom: 15px; }}
            .detail {{ margin-bottom: 10px; }}
            .label {{ font-weight: bold; margin-right: 5px; color: #555; }}
        </style>
    </head>
    <body>
        <div class="container">
            <div class="header">AWS Glue - Atención ⚠️</div>
            <p>Hola Ingenier@ de Datos 👋,</p>
            <p>Ha ocurrido un error en el siguiente proceso de Glue en la task HASH PROCESSING de ECS.</p>
            <div class="detail"><span class="label">⚙️ Proceso:</span> {process_name}</div>
            <div class="detail"><span class="label">🗃️ Archivo:</span> {file_name}</div>
            <div class="detail"><span class="label">🐞 Tipo de error:</span> {error_type}</div>
            <div class="detail"><span class="label">🔎 Detalles adicionales:</span> {additional_info}</div>
            <p>Por favor, verifique los logs de ejecucion para mas detalle!</p>
        </div>
    </body>
    </html>
    """
    # --- 3. Publicación del mensaje (Manejo de excepciones heredado de publish_message_to_sns) ---
    try:
        # Llamamos a la función anterior. Si falla, esta función propagará la excepción.
        publish_message_to_sns(
            subject=f"Error en el proceso {process_name}", message=message_html
        )
        print(f"Correo de excepción enviado para el proceso: {process_name}")

    except Exception as e:
        # Capturamos cualquier error que provenga de publish_message_to_sns
        error_message = f"Fallo crítico al intentar enviar la notificación de error por SNS para el proceso '{process_name}': {str(e)}"
        print(f"ERROR CRÍTICO (Notificación): {error_message}")
        # Relanzamos la excepción original para que el manejador global la capture.
        raise RuntimeError(error_message) from e


def clean_column(col: pd.Series) -> pd.Series:
    """
    HPE: 024
    Descripción: Limpia espacios y comillas de una columna (pd.Series) de texto.
    Args:
        col (pd.Series): La columna del DataFrame a procesar.
    Returns:
        pd.Series: La columna procesada (si es tipo texto) o la original (si no es texto).
    Manejo de errores: Lanza TypeError si la entrada no es una pd.Series o RuntimeError si falla el procesamiento.
    """
    if not isinstance(col, pd.Series):
        raise TypeError(
            f"El argumento 'col' debe ser un objeto pandas.Series. Tipo recibido: {type(col).__name__}"
        )
    try:
        # --- 2. Lógica de limpieza con manejo de errores interno ---
        # Verificamos si el dtype es de texto (object o string nativo de pandas)
        if col.dtype == object or col.dtype.name.startswith("string"):
            # Usamos métodos vectorizados .str para mayor eficiencia y robustez
            cleaned_col = (
                col.astype(str).str.strip().str.replace('"', "").str.replace("'", "")
            )
            cleaned_col = cleaned_col.mask(pd.isna(col), "")
            return cleaned_col
        else:
            # Si la columna no es de texto, la retornamos sin modificar.
            print(
                f"Advertencia: La columna no es tipo texto ({col.dtype}). Se retorna sin modificar."
            )
            return col

    except Exception as e:
        # Capturamos cualquier error que ocurra durante la operación de limpieza
        error_message = (
            f"Ocurrió un error inesperado durante la limpieza de la columna: {str(e)}"
        )
        print(f"ERROR: {error_message}")
        raise RuntimeError(error_message) from e


def apply_special_functions(data: pd.DataFrame, special_function_str: str, extra_args: Optional[Any] = None) -> pd.DataFrame:
    """
    HPE: 025
    Descripción: Aplica funciones especiales de transformación al DataFrame basándose en una cadena de instrucciones.
    Args:
        data (pd.DataFrame): El DataFrame base a transformar.
        special_function_str (str): Cadena de instrucciones. Ejemplo: "func1:argA:col1, func2:argB:col2".
        extra_args (Optional[Any]): Argumentos adicionales que se pasarán a las funciones invocadas.
    Returns:
        pd.DataFrame: El DataFrame transformado tras aplicar todas las funciones válidas.
    USO: Se utiliza en HPE: 028.
    Raises:
        TypeError: Si los argumentos de entrada no tienen el tipo correcto.
        ValueError: Si el formato de string de una función es inválido.
        RuntimeError: Si ocurre una excepción crítica dentro de alguna de las funciones invocadas.
    """
    
    # --- 1. Validaciones Iniciales (Fail Fast) ---
    if not isinstance(data, pd.DataFrame):
        raise TypeError(f"Error: El argumento 'data' debe ser pd.DataFrame. Recibido: {type(data).__name__}")

    if not isinstance(special_function_str, str):
        raise TypeError(f"Error: 'special_function_str' debe ser string. Recibido: {type(special_function_str).__name__}")

    # Limpieza y validación en caso de ser NULL
    clean_str = special_function_str.strip()
    if not clean_str or clean_str == "NULL":
        print("[INFO] No hay funciones especiales para aplicar.")
        return data

    # Parseo inicial de la lista de funciones
    functions_list: List[str] = [f.strip() for f in clean_str.split(",") if f.strip()]

    if not functions_list:
        print("[WARN] La cadena de funciones no contenía instrucciones válidas.")
        return data

    # --- 2. Iteración y Ejecución ---
    current_data = data

    for func_def in functions_list:
        # A. Parsing de la instrucción individual
        parts = func_def.split(":")
        
        if len(parts) < 2:
            # Error de configuración: Lo levantamos antes de intentar ejecutar nada
            raise ValueError(f"Formato incorrecto en definición: '{func_def}'. Formato esperado: 'func_name:args:col_out'")

        func_name = parts[0]
        results_column = parts[-1]

        # B. Obtención de la función
        # Buscamos la función en el scope global
        func_to_execute: Optional[Callable] = globals().get(func_name)

        if not callable(func_to_execute):
            print(f"[WARN] Función '{func_name}' no encontrada o no invocable. Se omite esta instrucción.")
            continue

        # C. Ejecución Segura
        try:
            print(f"[INFO] Ejecutando '{func_name}' -> Salida en: '{results_column}'")

            # Lógica de dispatch de argumentos
            if extra_args is not None:
                print(f"[INFO] -> Pasando argumentos extra tipo: {type(extra_args).__name__}")
                current_data = func_to_execute(current_data, func_def, extra_args)
            else:
                current_data = func_to_execute(current_data, func_def)

            print(f"[OK] '{func_name}' aplicada correctamente.")

        except Exception as e:
            # Captura de errores de la función externa
            error_msg = (
                f"Fallo crítico durante la ejecución de '{func_name}'. "
                f"Definición: '{func_def}'. Causa: {str(e)}"
            )
            print(f"[ERROR] {error_msg}")
            # 'from e' preserva el stack trace original para depuración
            raise RuntimeError(error_msg) from e

    return current_data


def parse_filename(
    filename: str, limite_particao: int = 5
) -> Tuple[str, str, str, str]:
    """
    HPE: 026
    Descripción: Normaliza y extrae tokens del nombre del archivo (fecha, partición, extensión).
    Args:
        filename (str): Nombre del archivo de entrada.
        limite_particao (int, opcional): Límite de dígitos para identificar la partición. Por defecto es 5.
    Returns:
        Tuple[str, str, str, str]: Una tupla con (nombre_base, fecha_ref_YYYYMMDD, particion, extension_mayusculas).
    Manejo de errores: Lanza TypeError o ValueError si las entradas son inválidas o si no se encuentran patrones requeridos.
    """
    if not isinstance(filename, str) or not filename.strip():
        raise TypeError("El argumento 'filename' debe ser una cadena no vacía.")
    if not isinstance(limite_particao, int) or limite_particao <= 0:
        raise ValueError("El argumento 'limite_particao' debe ser un entero positivo.")
    # Regex para encontrar fechas de 6 u 8 dígitos, no rodeadas por otros dígitos.
    REGEX_DATA_TOKEN = re.compile(r"(?<!\d)(\d{8})(?!\d)$|(?<!\d)(\d{6})(?!\d)$")

    try:
        p = Path(filename)
        base = p.stem.strip()
        ext = p.suffix.replace(".", "").upper().strip()

        print(f"Procesando Filename base: {base}")

        # --- 2. Localizar y validar la fecha de referencia (YYYYMMDD) ---
        m = REGEX_DATA_TOKEN.search(base)  # Esto ahora busca solo al final de 'base'
        if not m:
            raise ValueError(
                f"No se encontró una fecha válida (YYYYMMDD o YYYYMM) en el nombre del archivo: '{filename}'"
            )

        fecha_ref_raw = m.group(1) or m.group(2)
        print(f"Fecha extraída: {fecha_ref_raw}")

        fecha_ref_YYYYMMDD = fecha_ref_raw
        # Si la fecha está como YYYYMM, entonces concatenar '01' para formar una fecha completa
        if len(fecha_ref_raw) == 6:
            fecha_ref_YYYYMMDD = fecha_ref_raw + "01"

        # Validar si la fecha_ref_YYYYMMDD resultante es una fecha calendario real
        try:
            datetime.strptime(fecha_ref_YYYYMMDD, "%Y%m%d")
        except ValueError:
            raise ValueError(
                f"La fecha extraída '{fecha_ref_raw}' no es una fecha calendario válida."
            )

        # --- 3. Tokenización y localización del índice de la fecha ---
        tokens = re.split(r"[._\-]+", base)
        idx_data = -1

        # Intentar encontrar el índice exacto del token de fecha
        try:
            # Buscamos el token de 6 u 8 dígitos que se encontró originalmente
            idx_data = tokens.index(fecha_ref_raw)
        except ValueError:
            # Si no se encuentra exactamente como un token aislado, buscar si está contenido en uno
            for i, token in enumerate(tokens):
                if fecha_ref_raw in token:
                    idx_data = i
                    break

        if idx_data == -1:
            # Esto no debería ocurrir si REGEX_DATA_TOKEN.search tuvo éxito, pero es un seguro
            raise ValueError(
                f"No fue posible encontrar el token de fecha '{fecha_ref_raw}' dentro de los tokens del archivo: '{filename}'"
            )

        # --- 4. Extracción de texto y partición ---
        tokens_antes = [t for t in tokens[:idx_data] if t.strip()]
        tokens_depois = [t for t in tokens[idx_data + 1 :] if t.strip()]

        particion = ""

        # Partición antes de la fecha
        if tokens_antes:
            if tokens_antes[-1].isdigit() and len(tokens_antes[-1]) <= limite_particao:
                particion = tokens_antes[-1]
                tokens_antes = tokens_antes[:-1]

        # Partición después de la fecha (solo si no se encontró antes)
        if not particion and tokens_depois:
            if tokens_depois[0].isdigit() and len(tokens_depois[0]) <= limite_particao:
                particion = tokens_depois[0]

        texto_base = "_".join(tokens_antes)

        # Partición interna (últimos 5 dígitos del texto base)
        if not particion:
            m_tail = re.search(r"(\d{5,})$", texto_base)
            if m_tail:
                particion = m_tail.group(1)[-5:]

        # --- 5. Retorno de resultados normalizados ---
        return (
            str(texto_base or ""),
            str(fecha_ref_YYYYMMDD or ""),
            str(particion) if particion else "",
            str(ext or ""),
        )

    except ValueError as e:
        # Captura errores de validación y parsing y relanza con más contexto
        error_message = (
            f"Error de parsing en parse_filename para '{filename}': {str(e)}"
        )
        print(f"ERROR: {error_message}")
        raise ValueError(error_message) from e

    except Exception as e_general:
        # Capturar cualquier otro error inesperado y relanzarlo como RuntimeError
        error_message = f"Ocurrió un error inesperado en parse_filename para '{filename}': {str(e_general)}"
        print(f"ERROR: {error_message}")
        raise RuntimeError(error_message) from e_general


def mark_object_zero_byte(
    bucket: str,
    key: str,
    preserve_content_type: bool = True,
    preserve_metadata: bool = True,
    preserve_tags: bool = True,
    preserve_sse_s3: bool = True,
    extra_put_kwargs: Optional[Dict] = None,
) -> dict:
    """
    HPE: 027
    Descripción: Marca un objeto en S3 como archivo de cero bytes preservando metadatos.
    Args:
        bucket (str): Nombre del bucket de S3.
        key (str): Clave del objeto S3.
        preserve_content_type (bool): Preservar Content-Type.
        preserve_metadata (bool): Preservar Metadata.
        preserve_tags (bool): Preservar Tags.
        preserve_sse_s3 (bool): Preservar Server-Side Encryption.
        extra_put_kwargs (Optional[Dict]): Argumentos adicionales para put_object.
    Returns:
        dict: Respuesta de boto3.put_object().
    Manejo de errores: Lanza excepciones específicas (ValueError, PermissionError, RuntimeError, FileNotFoundError).
    """

    if not isinstance(bucket, str) or not bucket.strip():
        raise ValueError("El nombre del bucket no puede estar vacío.")
    if not isinstance(key, str) or not key.strip():
        raise ValueError("La clave del objeto (key) no puede estar vacía.")

    _s3 = boto3.client(
        "s3", config=Config(retries={"max_attempts": 10, "mode": "standard"})
    )
    head = {}
    tagging_str = None
    try:
        # --- 2. Lectura de metadatos/tags existentes (puede fallar si el objeto no existe) ---
        if preserve_content_type or preserve_metadata or preserve_sse_s3:
            try:
                head = _s3.head_object(Bucket=bucket, Key=key)
            except _s3.exceptions.NoSuchKey as e:
                # Si el objeto no existe, es un error fatal para esta operación
                raise FileNotFoundError(
                    f"El objeto de origen no existe: s3://{bucket}/{key}"
                ) from e
            except ClientError as e:
                raise RuntimeError(
                    f"Error de S3 al obtener HEAD del objeto: {e.response['Error']['Message']}"
                ) from e

        if preserve_tags:
            try:
                # Obtener tags, si existen
                tagset = _s3.get_object_tagging(Bucket=bucket, Key=key).get(
                    "TagSet", []
                )
                if tagset:
                    tagging_str = urlencode({t["Key"]: t["Value"] for t in tagset})
            except _s3.exceptions.NoSuchKey:
                # Ya manejado por head_object, pero por seguridad
                pass
            except ClientError as e:
                raise RuntimeError(
                    f"Error de S3 al obtener tags del objeto: {e.response['Error']['Message']}"
                ) from e
            except Exception as e:
                raise RuntimeError(
                    f"Error inesperado al procesar tags: {str(e)}"
                ) from e

        # --- 3. Preparación de argumentos para put_object ---
        put_kwargs = dict(
            Bucket=bucket, Key=key, Body=b""
        )  # Body=b"" crea un archivo de 0 bytes

        if preserve_content_type and "ContentType" in head:
            put_kwargs["ContentType"] = head["ContentType"]

        if preserve_metadata and "Metadata" in head:
            put_kwargs["Metadata"] = head.get("Metadata") or {}

        if preserve_sse_s3 and head.get("ServerSideEncryption") == "AES256":
            put_kwargs["ServerSideEncryption"] = "AES256"

        if tagging_str:
            put_kwargs["Tagging"] = tagging_str

        if extra_put_kwargs:
            # Validar que extra_put_kwargs sea un diccionario
            if not isinstance(extra_put_kwargs, dict):
                raise TypeError(
                    f"El parámetro 'extra_put_kwargs' debe ser un diccionario."
                )
            put_kwargs.update(extra_put_kwargs)

        print(f"Marcando objeto s3://{bucket}/{key} como cero bytes.")

        # --- 4. Ejecución de put_object y manejo de errores ---
        return _s3.put_object(**put_kwargs)

    except NoCredentialsError as e:
        raise RuntimeError(
            "No se encontraron credenciales de AWS. Configure AWS CLI o variables de entorno."
        ) from e
    except PartialCredentialsError as e:
        raise RuntimeError("Credenciales de AWS incompletas o no válidas.") from e
    except ClientError as e:
        error_code = e.response.get("Error", {}).get("Code")
        if error_code == "AccessDenied":
            raise PermissionError(
                f"Acceso denegado para escribir en s3://{bucket}/{key}. Verifique permisos IAM."
            ) from e
        else:
            raise RuntimeError(
                f"Error específico de cliente S3 al marcar objeto: {e.response['Error']['Message']}"
            ) from e
    except Exception as e:
        # Capturar cualquier otro error inesperado y relanzarlo como RuntimeError
        error_message = f"Ocurrió un error inesperado al marcar el objeto s3://{bucket}/{key} como cero bytes: {str(e)}"
        print(f"ERROR: {error_message}")
        raise RuntimeError(error_message) from e


def get_number_of_columns(file_path: str, is_fixed_width: bool = False) -> int:
    """
    HPE: 029
    Descripción: Determina el número de columnas de un archivo CSV o de ancho fijo.
    Args:
        file_path (str): Ruta al archivo local.
        is_fixed_width (bool): True si el archivo es de ancho fijo, False para delimitado.
    Returns:
        int: El número de columnas determinado.
    Manejo de errores: Lanza excepciones específicas (FileNotFoundError, ValueError, RuntimeError).
    """

    if not isinstance(file_path, str) or not file_path.strip():
        raise ValueError(
            "El argumento 'file_path' no puede ser una cadena vacía o nula."
        )
    if not os.path.exists(file_path):
        raise FileNotFoundError(
            f"El archivo especificado no existe en la ruta: '{file_path}'"
        )
    if not isinstance(is_fixed_width, bool):
        raise TypeError("El argumento 'is_fixed_width' debe ser un booleano.")

    # verificamos las variables de entorno
    try:
        skip_rows_val = builtins.skip_rows
        widths_param_val = builtins.widths_param
        parameters_val = builtins.parameters
        columns_list_val = builtins.columns_list
    except AttributeError as e:
        raise RuntimeError(
            f"Falta una variable global requerida para esta función: {str(e)}"
        ) from e

    try:
        if skip_rows_val == 0:
            if is_fixed_width:
                # Para archivos de ancho fijo
                try:
                    # Intentar parsear el JSON de anchos
                    widths_str = json.loads(widths_param_val)
                    if not isinstance(widths_str, list):
                        raise ValueError(
                            "El parámetro 'widths_param' debe deserializar a una lista JSON."
                        )
                    return len(widths_str)
                except json.JSONDecodeError as e:
                    raise ValueError(
                        f"Error al decodificar el JSON de anchos (widths_param): {e}"
                    ) from e

            else:
                # Para archivos delimitados
                separator = parameters_val.get("separator_file_read", ";")
                encoding = parameters_val.get("encoding_file_read", "utf-8")

                # Intentar leer solo la primera fila
                header_df = pd.read_csv(
                    file_path, sep=separator, encoding=encoding, nrows=1, dtype=str
                )
                return len(header_df.columns)
        else:
            # Si hay skip_rows > 0, el número de columnas se toma de columns_list (externa)
            if not isinstance(columns_list_val, list):
                raise TypeError("La variable global 'columns_list' debe ser una lista.")
            return len(columns_list_val) if columns_list_val else 0

    except pd.errors.EmptyDataError as e:
        raise ValueError(
            f"El archivo CSV está vacío o no contiene datos: '{file_path}'"
        ) from e
    except pd.errors.ParserError as e:
        raise ValueError(
            f"Error al parsear el archivo CSV. Verifique el separador ('{separator}') o el formato: {e}"
        ) from e
    except IOError as e:
        raise RuntimeError(
            f"Error de E/S al intentar leer el archivo local: {e}"
        ) from e
    except Exception as e:
        # Captura cualquier otro error inesperado y relanza como RuntimeError
        error_message = f"Ocurrió un error inesperado al determinar el número de columnas del archivo: {str(e)}"
        print(f"ERROR: {error_message}")
        raise RuntimeError(error_message) from e


def process_file_generic(
    parameters: dict,
    bucket_name: str,
    path_local_landing_zone: str,
    table_name: str,
    file_size_mb: float,
):
    """
    HPE: 028
    Descripción: Función principal que orquesta el procesamiento genérico de archivos desde S3.
    Args:
        parameters (dict): Diccionario de parámetros de configuración.
        bucket_name (str): Nombre del bucket de S3.
        path_local_landing_zone (str): Ruta local en la zona de aterrizaje.
        table_name (str): Nombre de la tabla de destino.
        file_size_mb (float): Tamaño del archivo en MB.
    Manejo de errores: Captura errores, imprime contexto y relanza para manejo global.
    """

    uruguay_tz = timezone(timedelta(hours=-3))
    processing_start = datetime.now(uruguay_tz).strftime("%Y-%m-%d %H:%M:%S")
    file_path = None

    try:
        # --- 1. Validaciones de Entradas y Preparación Inicial ---
        if not isinstance(parameters, dict) or not parameters:
            raise ValueError(
                "El parámetro 'parameters' debe ser un diccionario no vacío."
            )
        if not isinstance(bucket_name, str) or not bucket_name.strip():
            raise ValueError("El parámetro 'bucket_name' no puede estar vacío.")
        if (
            not isinstance(path_local_landing_zone, str)
            or not path_local_landing_zone.strip()
        ):
            raise ValueError(
                "El parámetro 'path_local_landing_zone' no puede estar vacío."
            )
        if not isinstance(table_name, str) or not table_name.strip():
            raise ValueError("El parámetro 'table_name' no puede estar vacío.")
        if not (isinstance(file_size_mb, (int, float)) and file_size_mb >= 0):
            raise TypeError("El parámetro 'file_size_mb' debe ser un número positivo.")

        file_path = parameters.get("specific_file", "")  # Clave del archivo S3
        if not file_path:
            raise ValueError(
                "El parámetro 'specific_file' no se encontró o está vacío en los parámetros."
            )

        clear_s3_directory(bucket_name, "tracking/")
        str_arquivo = file_path.split("/")[-1]
        path_file_full = f"s3://{bucket_name}/{file_path}"
        extension_file = parameters.get("extension_file", "CSV")
        separator_file_read = parameters.get("separator_file_read", ";")
        widths_param = parameters.get("widths", None)
        widths_str = (
            json.loads(widths_param)
            if widths_param and widths_param not in ["", "NULL"]
            else None
        )
        columns_names = parameters.get("column_names", "")
        columns_list = (
            [c.strip() for c in columns_names.split(",")] if columns_names else None
        )

        if not columns_list:
            raise ValueError(
                "ERROR CRITICO: parametro 'columns_names' debe ser siempre registrado en el DYNAMODB"
            )

        skip_rows = int(parameters.get("skip_rows", 0))
        n_col_expected = len(columns_list)
        usecols = range(n_col_expected) if n_col_expected is not None else None

        # --- 2. Lectura del Archivo desde S3 ---
        data = pd.DataFrame()
        try:
            if (
                extension_file.lower() in {"dat", "txt"}
                and separator_file_read == "NULL"
            ):
                n_cols = get_number_of_columns(path_file_full, is_fixed_width=True)
                if not widths_str or n_cols != len(widths_str):
                    raise ValueError(
                        "La lista de anchos (widths) no coincide con el número de columnas esperado."
                    )
                data = pd.read_fwf(
                    path_file_full,
                    widths=widths_str[:n_cols],
                    encoding=parameters.get("encoding_file_read", "utf-8"),
                    skiprows=skip_rows,
                    names=columns_list if skip_rows > 0 else None,
                    dtype=str,
                )
            elif extension_file.lower() in {"csv", "txt", "lis", "dat"}:
                data = pd.read_csv(
                    path_file_full,
                    sep=separator_file_read,
                    encoding=parameters.get("encoding_file_read", "utf-8"),
                    dtype=str,
                    skiprows=skip_rows if skip_rows > 0 else None,
                    header=None,
                    usecols=usecols,
                    storage_options={"anon": False},
                )
            else:
                raise ValueError(
                    f"Extensión de archivo no soportada: '{extension_file}'"
                )

        except Exception as e:
            raise RuntimeError(
                f"Error al leer el archivo S3 '{path_file_full}'. Verifique formato, encoding o permisos: {str(e)}"
            ) from e

        # --- 3. Validación y Limpieza de Columnas ---
        # data.shape[1] devuelve el número de columnas leídas
        n_col_read = data.shape[1]
        if n_col_read != n_col_expected:
            if n_col_read > n_col_expected:
                print(
                    f"Aviso: El archivo tiene {n_col_read} col., se esperan {n_col_expected}. Se truncará."
                )
                data = data.iloc[:, :n_col_expected]
            else:
                raise ValueError(
                    f"El archivo tiene {n_col_read} col., menos que las {n_col_expected} esperadas. Verifique separador."
                )
        data.columns = columns_list
        data.columns = data.columns.str.strip()
        data = data.apply(clean_column)

        # --- 4. Extracción de Metadatos y Estadísticas Iniciales ---
        current_time = datetime.now(uruguay_tz)
        s3_client = boto3.client("s3")
        try:
            file_info = s3_client.head_object(Bucket=bucket_name, Key=file_path)
            file_creation_date = file_info["LastModified"].strftime("%Y-%m-%d")
            file_creation_time = file_info["LastModified"].strftime("%H:%M:%S")
        except ClientError:
            file_creation_date = current_time.strftime("%Y-%m-%d")
            file_creation_time = current_time.strftime("%H:%M:%S")
        modification_date, modification_time = file_creation_date, file_creation_time

        fecha_ref = extract_fecha_ref(str_arquivo)
        total_lines_count = count_lines_in_s3_file(bucket_name, file_path)

        stats_data = {
            "bucket_name": bucket_name,
            "path_local": "/".join(file_path.split("/")[:-1]),
            "filename_path_local": "/".join(str_arquivo.split("/")[-1].split(".")[:-1]),
            "extension_file_source": str_arquivo.split(".")[-1].lower(),
            "validated_files_source": 1,
            "total_lines": total_lines_count,  # cambie valida por 1 y total_lines que es entero se pasaba a STR
            "file_creation_date": file_creation_date,
            "file_creation_time": file_creation_time,
            "modification_date": modification_date,
            "modification_time": modification_time,
            "path_s3": "/".join(file_path.split("/")[:-1]),
            "folder_s3": file_path,
            "processing_start": processing_start,
            "creation_date_full": f"{file_creation_date} {file_creation_time}",
            "partition_date": fecha_ref,
            "fecha_ref": fecha_ref,
            "table_name": table_name,
        }
        save_statistics_initial(**stats_data)

        # --- 5. Aplicación de Transformaciones y Manipulación de Filas ---
        pd.set_option("display.max_columns", None)

        if (
            "add_columns" in parameters
            and parameters["add_columns"]
            and parameters["add_columns"] != "NULL"
        ):
            print("--> Aplicando Add Columns...OK")
            data = add_columns(data, parameters["add_columns"])

        if (
            "rename_columns" in parameters
            and parameters["rename_columns"]
            and parameters["rename_columns"] != "NULL"
        ):
            print("--> Aplicando Rename Columns...OK")
            rename_mapping = dict(
                pair.split(":") for pair in parameters["rename_columns"].split(",")
            )
            data = rename_columns(data, rename_mapping)

        if (
            "date_format" in parameters
            and parameters["date_format"]
            and parameters["date_format"] != "NULL"
        ):
            print("--> Aplicando Date Format...OK")
            data = dateFormat(data, parameters["date_format"])

        special_functions = parameters.get("special_functions", "NULL")
        if special_functions and special_functions != "NULL":
            print(
                f"--> Aplicando funciones especiales...OK. Función/es a ejecutar: {special_functions}"
            )
            data = apply_special_functions(data, special_functions)

        if (
            "hash_columns" in parameters
            and parameters["hash_columns"]
            and parameters["hash_columns"] != "NULL"
        ):
            print(f"--> Aplicando Hash Columns...OK")
            data = apply_hash(data, parameters["hash_columns"])

        if (
            "drop_columns" in parameters
            and parameters["drop_columns"]
            and parameters["drop_columns"] != "NULL"
        ):
            print("--> Aplicando Drop Columns...OK")
            drop_columns_list = parameters["drop_columns"].split(",")
            data = drop_columns(data, drop_columns_list)

        # Simulación de tu DataFrame 'data' y diccionario 'parameters' para probar la lógica.
        # data = pd.DataFrame({'canal': ['SWMICUENTA', 'WSMICTA', 'OTRO'], 'usuario': ['123', '555', '123']})
        # parameters = {"replace_value": {"S": "canal:SWMICUENTA:WSMICTA,usuario:123:1234"}}
        try:
            if (
                "replace_value" in parameters
                and parameters["replace_value"]
                and parameters["replace_value"] != "NULL"
            ):
                print("--> Aplicando Replace Value...")

                # Paso CLAVE: Acceder al valor interno del diccionario anidado (ej: el valor de la clave "S")
                # Asumimos que solo hay un valor clave (el primer elemento de .values())
                # Obtenemos la cadena "canal:SWMICUENTA:WSMICTA,usuario:123:1234"
                replace_definition_str = list(parameters["replace_value"].values())[0]

                # Dividimos por coma si hay múltiples campos a reemplazar (Caso 2)
                field_replacements_list = replace_definition_str.split(",")

                for field_def in field_replacements_list:
                    # Dividimos cada definición en campo, valor_actual, valor_nuevo
                    try:
                        col_name, old_value, new_value = field_def.split(":")

                        if col_name in data.columns:
                            # Aplicamos el replace usando el método .replace de Pandas Series
                            data[col_name] = data[col_name].replace(
                                old_value, new_value
                            )
                            print(
                                f"    Reemplazado en columna '{col_name}': '{old_value}' por '{new_value}'"
                            )
                        else:
                            # Si la columna especificada no existe, se registra una advertencia y se sigue.
                            print(
                                f"    ADVERTENCIA: Columna '{col_name}' no encontrada en el DataFrame."
                            )

                    except ValueError:
                        # Maneja casos donde el formato 'campo:valor_actual:valor_nuevo' es incorrecto
                        print(
                            f"    ERROR de formato. La definición '{field_def}' no sigue el patrón esperado."
                        )
                        continue  # Continúa con el siguiente elemento si uno falla

                print("--> Aplicando Replace Value...OK")

        except Exception as e:
            # Captura errores específicos de este bloque
            print(f"ERROR en el bloque de Replace Value: {e}")
            # Puedes decidir si relanzar el error o simplemente loguearlo y continuar
            # raise RuntimeError(f"Error procesando replace_value: {e}") from e

        delete_last_row = int(parameters.get("delete_last_row", 0))
        if delete_last_row > 0:
            data = data.iloc[:-delete_last_row]
            print(f"--> {delete_last_row} línea(s) removida(s) con éxito.")
        else:
            print("--> Ninguna línea será removida del final del archivo.")

        # --- 6. Definición del Nombre de Salida y Escritura en S3 ---
        regex_pattern = parameters.get("regex_pattern", "NULL")
        filename_output = parameters.get("filename_output", "NULL")
        path_s3 = parameters.get("path_s3", "PATH_ERROR")
        if regex_pattern == "NULL" or filename_output == "NULL":
            raise ValueError(
                "Los parámetros 'regex_pattern' y 'filename_output' deben estar definidos en DynamoDB."
            )

        # Crear la estructura de tupla que espera defined_filename_output
        data_tuples = [(regex_pattern, filename_output)]
        extension_file_target = parameters.get("extension_file_target", "csv")
        nome_saida = defined_filename_output(str_arquivo, data_tuples)

        if nome_saida.startswith("Regex"):
            # Este caso es ahora manejado por la excepción dentro de defined_filename_output
            # Si llegamos aquí, algo inesperado pasó, pero marcamos el objeto de origen como procesado
            print(
                "ATENCIÓN: Se usará el nombre por defecto debido a un fallo de regex previo. Marcando origen."
            )
            mark_object_zero_byte(bucket_name, file_path)
            # Opcional: podrías lanzar un error aquí si el nombre de salida es crítico
        else:
            filename_s3 = (
                f"transient-zone/{path_s3}/{nome_saida}.{extension_file_target.lower()}"
            )
            if float(file_size_mb) > 4500:
                save_largefile_to_s3_transient_zone(bucket_name, filename_s3, data)
            else:
                save_to_s3_transient_zone(bucket_name, filename_s3, data)
            # Marcar siempre el archivo de origen como procesado después de una subida exitosa
            mark_object_zero_byte(bucket_name, file_path)

        # --- 7. Estadísticas Finales y Tracking de Resultados ---
        path_local_target = f"landing-zone/{path_local_landing_zone}"
        filename_path_local_target = os.path.dirname(f"s3://{bucket_name}/{file_path}")
        filename_s3_target = file_path.split("/")[-1]
        processing_end = datetime.now(uruguay_tz).strftime("%Y-%m-%d %H:%M:%S")

        save_statistics_final(
            bucket_name,
            path_local_target,
            filename_path_local_target,
            filename_s3_target,
            extension_file_target,
            str(processing_end),
            str(processing_start),
        )
        generate_tracking_results(bucket_name)

    except Exception as e:
        error_message = (
            f"ERROR CRÍTICO DURANTE EL PROCESAMIENTO DEL ARCHIVO {file_path}: {str(e)}"
        )
        print("-" * 60)
        print(error_message)
        print("-" * 60)
        raise RuntimeError(error_message) from e


# Bloque principal
if __name__ == "__main__":
    print("### INICIANDO HASH PROCESSING ECS ###")

    parser = argparse.ArgumentParser(description="Processar parâmetros de entrada.")

    # Adicionar argumentos esperados
    parser.add_argument("--bucket_name", type=str, required=True)
    parser.add_argument("--file_path", type=str, required=True)
    parser.add_argument("--path_local", type=str, required=True)
    parser.add_argument("--file_size_mb", type=str, required=True)
    parser.add_argument("--table_name", type=str, required=True)

    # Analisar os argumentos
    args = parser.parse_args()

    # Acessar os valores dos argumentos
    bucket_name = args.bucket_name
    file_path = args.file_path
    path_local_landing_zone = args.path_local
    # try para pruebas que estuve haciendo forzando que sea un float, ya que llegaba como string
    try:
        file_size_mb = float(args.file_size_mb)
    except ValueError:
        raise ValueError("El argumento '--file_size_mb' debe ser un número válido.")
    table_name = args.table_name

    # Exibir os valores dos argumentos
    print("#" * 10 + "Inicio Bloque de Argumentos" + "#" * 10)
    print(f"bucket_name: {bucket_name}")
    print(f"file_path: {file_path}")
    print(f"path_local: {path_local_landing_zone}")
    print(f"file_size_mb: {file_size_mb}")
    print(f"table_name: {table_name}")
    print("-" * 10 + "Fin Bloque de Argumentos" + "-" * 10)

    # Recupera os valores esperados
    job_run_id = "EcsJob"
    job_name = "EcsTask"
    s3_key = f"parameters/latam_parameter_{path_local_landing_zone.replace('/','_').lower()}.json"

    print("#" * 10 + "INICIO PARAMETROS RECEBIDOS" + "#" * 10)
    print(f"# JOB RUN ID: {job_run_id}")
    print(f"# JOB NAME: {job_name}")
    print(f"# Nome do bucket: {bucket_name}")
    print(f"# Nome do arquivo: {file_path}")
    print(f"# Path Local: {path_local_landing_zone}")
    print(f"# File Size MB: {file_size_mb}")
    print(f"# Table_name: {table_name}")
    print(f"# Archivo de parametro {s3_key} encontrado en s3://{bucket_name}/{s3_key}")
    print("#" * 10 + "FIN PARAMETROS RECEBIDOS" + "#" * 10)

    # --- GESTION DE EXCEPCIONES GLOBAL ---
    try:
        # Carrega o JSON com parâmetros do S3
        parameters = load_json_s3(bucket_name, s3_key)
        print(f"Parametros del json: {parameters}")
        if parameters:
            # Adiciona o archivo específico aos parâmetros
            parameters["specific_file"] = file_path
            # Llama a la función principal que maneja sus propias excepciones y las relanza como RuntimeError
            process_file_generic(
                parameters,
                bucket_name,
                path_local_landing_zone,
                table_name,
                file_size_mb,
            )
        else:
            # Caso de error: parámetros no encontrados
            error_message = "Ningún parámetro encontrado en el archivo JSON."
            raise ValueError(
                error_message
            )  # Forzamos una excepción para usar el manejador global

    except Exception as e:
        # Manejador de excepción global
        error_message_detail = f"Error en la ejecución principal: {e}"
        print(error_message_detail)

        # Lógica de respaldo: Mover archivo a error zone y marcar origen
        if float(file_size_mb) > 4500:
            print(
                "#" * 10 + " LARGE FILE ERROR: Moviendo a backup de errores " + "#" * 10
            )
            move_largefile_to_backup(
                bucket_name,
                file_path,
                f"landing-zone-error/{path_local_landing_zone}/{os.path.basename(file_path)}",
            )
        else:
            print(
                "#" * 10
                + " REGULAR FILE ERROR: Moviendo a backup de errores "
                + "#" * 10
            )
            move_to_backup(
                bucket_name,
                file_path,
                f"landing-zone-error/{path_local_landing_zone}/{os.path.basename(file_path)}",
            )

        # Marcar el objeto original como 0 bytes (procesado con error)
        mark_object_zero_byte(bucket_name, file_path)

        # Enviar notificación de correo usando la función centralizada
        send_mail_exception(
            file_name=file_path,
            process_name="main",
            error_type=type(e).__name__,
            additional_info=error_message_detail,
        )
        raise
