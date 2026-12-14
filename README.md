# Proyecto Final Unidad 5: Analítica de Emergencias Línea 123 (Bogotá)

**Universidad de La Sabana - Maestría en Analítica Aplicada**  
**Asignatura:** Herramientas de Big Data (Unidad 5: Casos prácticos integrados)  
**Docente:** Hugo Franco Triana  
**Integrantes:** Angie Lorena Calderón F., Carlos Augusto García C., Francisco Javier Lamilla L. y Jorge Luis Cáceres M.  
**Fuente de datos:** Secretaría Distrital de Salud de Bogotá - Portal de Datos Abiertos (24 meses: noviembre 2024 a octubre 2026)

## 1. Sobre este proyecto
En este repositorio reunimos el trabajo final del curso de Herramientas de Big Data, aplicado a los registros públicos de llamadas de urgencias y emergencias de la Línea 123 de Salud en Bogotá.

A partir de lo que habíamos trabajado en las unidades anteriores (especialmente el prototipo de la Unidad 4, que estaba hecho en Pandas sobre 12 meses), reorganizamos el código en funciones y lo pasamos a **PySpark** para poder procesar **24 meses completos** de información sin problemas de memoria. El flujo cubre desde la descarga de los datos y su almacenamiento en formato Parquet, hasta el procesamiento en Spark y la generación del tablero interactivo en HTML. Además, probamos el mismo notebook en **Databricks Community/Free Edition** para comprobar que funciona también en un entorno en la nube.

- **Video de sustentación (máx. 12 min):** [Ver video en OneDrive (Universidad de La Sabana)](https://unisabanaedu-my.sharepoint.com/:v:/g/personal/angiecafa_unisabana_edu_co/IQDqpvycx6OqSKnfZ-WZNw-MAQATED8eAl6e9YMvbsDvJd4?e=FBwK8R)

## 2. Organización del repositorio
```text
entrega-5-bigdata/
├── README.md                                                     # Documentación principal del proyecto
├── .gitignore                                                    # Exclusiones de archivos temporales y pesados
├── Actividad 1_Auditoria y Optimizacion/
│   └── U5_Proyecto_Final_EndToEnd_Linea123.ipynb                 # Notebook optimizado (Google Colab)
└── Actividad 2_Proyecto Final/
    ├── Parte A_Sistema_EndToEnd/
    │   ├── Dashboard_Linea123_24M.html                           # Tablero interactivo (24 meses)
    │   ├── kpis_u5_24m.csv                                       # Indicadores principales (24 meses)
    │   ├── benchmark_u5_24m.csv                                  # Comparación Pandas vs. PySpark
    │   ├── escalabilidad_u5_24m.csv                              # Pruebas de tiempo de 6 a 24 meses
    │   └── Evidencia Colab/
    │       └── Evidencia Colab.png                               # Captura de ejecución en Google Colab
    ├── Parte B_Validacion_Databricks/
    │   ├── U5_Proyecto_Final_EndToEnd_Linea123.ipynb             # Notebook ejecutado en Databricks
    │   ├── U5_Proyecto_Final_EndToEnd_Linea123.dbc               # Archivo exportado de Databricks
    │   └── Evidencia Databricks/
    │       └── evidencia_databricks.png                          # Captura de ejecución en Databricks
    ├── Parte C_Documentacion/
    │   ├── Reporte_Final_U5_Linea123.html                        # Reporte final (versión fuente)
    │   └── Reporte Final Unidad 5 - Línea 123 Bogotá.pdf         # Reporte final en PDF
    └── Parte D_Sustentacion_Video/
        ├── Presentación/
        │   └── Presentacion_Visual_Resultados_U5_Linea123.pptx   # Diapositivas de la sustentación
        └── Video/
            └── video_link.md                                     # Enlace al video de sustentación (máx. 12 min)
```

## 3. Cómo ejecutar el proyecto

### En Google Colab
1. Abrir [Google Colab](https://colab.research.google.com/) y cargar el archivo `U5_Proyecto_Final_EndToEnd_Linea123.ipynb`.
2. Ejecutar todas las celdas desde el menú **Entorno de ejecución > Ejecutar todas**.
3. La primera parte instala automáticamente las librerías necesarias (`pyspark`, `plotly`, `requests` y `psutil`).
4. Luego el notebook consulta la API de Datos Abiertos de Bogotá (`b99881e0-8750-4fa8-af6c-3f30c9e38708`), descarga los 24 archivos mensuales (`2024-11` a `2026-10`) con reintentos automáticos por si falla la conexión, y guarda los datos en formato Parquet organizados por mes (`PERIODO_FUENTE`).
5. Al terminar, genera el tablero `Dashboard_Linea123_24M.html` y los tres archivos CSV de resultados en `/content/linea123_u5/salidas/` (y los copia a Google Drive si está conectado).

### En Databricks (Community / Free Edition)
1. Ingresar a Databricks, ir a **Workspace > Users > tu usuario**, hacer clic en los tres puntos (`⋮`) y seleccionar **Import** para subir el archivo `.ipynb` (o el `.dbc`).
2. Conectar el notebook a **Serverless** (o al clúster disponible) y presionar **Run all**.
3. El código detecta automáticamente que está corriendo en Databricks, guarda los archivos Parquet en un volumen de Unity Catalog (`/Volumes/workspace/default/linea123_u5/parquet_24m`), limpia las fechas con formatos distintos y muestra el resumen de validación al final.

## 4. Optimizaciones aplicadas en PySpark
Al revisar el notebook de la Unidad 4 notamos que tenía 180 celdas de código sueltas en Pandas y casi ningún manejo de errores. Para mejorar el código y aprovechar Spark aplicamos estos cambios:

- **Código en funciones y manejo de errores (`try-except`):** separamos cada paso (descarga, lectura, limpieza, indicadores, pruebas de tiempo y dashboard) en funciones con bloques `try-except` y mensajes de control (`logging`) para ubicar fácilmente cualquier fallo.
- **Broadcast Joins (`F.broadcast()`):** las tres tablas pequeñas que usamos para estandarizar nombres (localidades con 22 filas, tipos de incidente con 9 reglas y prioridades con 9 equivalencias) pesan menos de 1 MB. Al marcarlas con `F.broadcast()`, Spark las copia en memoria para hacer los cruces mucho más rápido sin mover innecesariamente los datos grandes.
- **Ajuste de particiones (`2-3 × núcleos`):** por defecto Spark usa 200 particiones, lo cual es exagerado para el tamaño de este dataset. Lo ajustamos a 3 veces el número de núcleos disponibles: **6 particiones** en Google Colab (2 núcleos) y **12 particiones** en Databricks (4 núcleos).
- **Formato Parquet y selección de columnas:** pasamos los 24 CSV a Parquet particionado por mes y leemos únicamente las 6 columnas que realmente se necesitan para el análisis y el tablero.
- **Uso selectivo de `.persist()`:** guardamos en caché solamente el DataFrame final de incidentes (`df_incidentes_spark`), porque es el único que se reutiliza varias veces (para conteos, validación de nulos, indicadores y tabla del dashboard), y al terminar liberamos la memoria con `.unpersist()`.
- **Agregación en Spark antes del dashboard:** en lugar de pasar todos los registros crudos a Pandas, primero agrupamos los datos en Spark y llevamos al tablero únicamente el resumen ya calculado.

## 5. Principales resultados (24 meses: nov 2024 - oct 2026)

### Resumen de ejecución
| Indicador | Google Colab (Spark 4.0.5, 2 núcleos, 6 part.) | Databricks (Spark 4.2.0, 4 núcleos, 12 part.) |
| :--- | :---: | :---: |
| Periodo analizado | 24 meses (`2024-11-01` a `2026-10-31`) | 24 meses (`2024-11-01` a `2026-10-31`) |
| Registros analíticos | 209.594 | 229.177* |
| Incidentes únicos | 195.681 | 214.311* |
| Incidentes de salud mental | 34.073 (17,41 %) | 37.740 (17,61 %) |
| Incidentes Críticos + Altos | 152.336 (77,85 %) | 167.682 (78,24 %) |
| Nulos en campos clave | 0 | 0 |
| Tamaño del Dashboard HTML | 7,56 MB | 8,10 MB |

*\*En Databricks ajustamos la lectura de fechas para evitar errores con el modo estricto de Spark 4.2, y ese cambio permitió recuperar alrededor de 18.630 registros que venían con formatos de fecha irregulares en los archivos originales.*

### Comparación de rendimiento (Benchmark 24 meses)
| Prueba | Tiempo (s) | Cambio RAM Driver (MB) | Incidentes procesados | Velocidad (inc/s) |
| :--- | :---: | :---: | :---: | :---: |
| Pandas (sin distribución, CSV) | 2,126 | +15,50 | 170.364 | 80.133,0 |
| PySpark Baseline (CSV, sin optimizar) | 13,754 | 0,00 | 223.982 | 16.284,8 |
| PySpark Optimizado (Parquet + Broadcast + 6 part. + Persist) | 17,774 | 0,00 | 195.681 | 11.009,4 |

### Prueba de escalabilidad en PySpark (de 6 a 24 meses)
| Ventana | Registros | Tiempo (s) | Velocidad (reg/s) |
| :---: | :---: | :---: | :---: |
| 6 meses | 54.486 | 3,116 | 17.488,7 |
| 12 meses | 112.101 | 6,110 | 18.347,6 |
| 18 meses | 174.447 | 4,235 | 41.196,1 |
| 24 meses | 239.782 | 5,715 | 41.955,2 |

Al pasar de 6 a 24 meses (4,4 veces más datos), el tiempo solo subió 1,83 veces y la velocidad de procesamiento más que se duplicó (+140 %), mostrando que Spark aprovecha mejor sus recursos a medida que crece el volumen.

## 6. Evidencias de ejecución

### Google Colab (Apache Spark 4.0.5)
![Ejecución exitosa en Google Colab](Actividad%202_Proyecto%20Final/Parte%20A_Sistema_EndToEnd/Evidencia%20Colab/Evidencia%20Colab.png)

### Databricks Free Edition (Apache Spark 4.2.0)
![Ejecución exitosa en Databricks](Actividad%202_Proyecto%20Final/Parte%20B_Validacion_Databricks/Evidencia%20Databricks/evidencia_databricks.png)
