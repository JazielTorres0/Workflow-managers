# Introducción

En este documento detalla las mejoras implementadas en el flujo ETL desarrollado con Prefect para la extracción,
transformación y carga (ETL) de datos desde la API de quejas de consumidores del gobierno de EE.UU. hacia una
base de datos SQLite. El objetivo de estas mejoras es aumentar la tolerancia a fallas, mejorar la eficiencia y
mantenibilidad del código.

# Problemas identificados y soluciones aplicadas

Problema:

    -La API puede fallar por problemas de conexión o errores de servidor.
    -date_recieved estaba mal escrito (debería ser date_received).
    -Posible falta de datos en algunos campos.
    -La base de datos SQLite no tenía índices ni restricciones de duplicados.
    -No hay notificación en caso de errores en el flujo.
    -No hay reintentos si la API falla temporalmente.
    -No hay monitoreo estructurado del flujo.

Solución aplicada:

    -Se agregó manejo de errores con tryexcept y requests.exceptions.RequestException.
    -date_recieved estaba mal escrito (debería ser date_received).
    -Se añadieron valores predeterminados en caso de valores None o faltantes.
    -Se definió una clave primaria compuesta y se usó INSERT OR IGNORE.
    -Se agregó integración con Slack para alertas en fallos.
    -Se usó @task(retries=3, retry_delay_seconds=5) en Prefect.
    -Se agregaron logs con self.logger.info().

Beneficio:

    -Evita que el flujo falle por problemas externos.
    -Garantiza la extracción de datos correctos.
    -Evita fallos por datos incompletos.
    -Evita duplicados y mejora la eficiencia de consultas.
    -Permite detectar problemas en tiempo real.
    -Reduce la probabilidad de fallos por errores momentáneos.
    -Facilita la depuración y supervisión del flujo ETL.

# Conclusión
Las mejoras implementadas han permitido que el flujo ETL sea más robusto, eficiente y tolerante a fallas. Con estas optimizaciones, el sistema ahora:

    • Maneja errores de red y API sin interrumpir el flujo.
    • Corrige errores de transformación de datos y asigna valores predeterminados.
    • Evita duplicados en la base de datos mediante claves primarias.
    • Monitorea el proceso con logs y permite su supervisión.
    • Notifica fallos en tiempo real mediante Slack
    • Implementa reintentos automáticos en caso de errores temporales.
    
Esto garantiza que la extracción, transformación y carga de datos funcione de manera estable y confiable en
producción.
