# Proyecto 2B Apache Spark en modo distribuido
**Dataset: Billionaires Statistics Dataset**

**Integrantes** 
- Nayeli Castillo
- Danny Cobos
- Valeria Chuncho
- Evelyn Riofrio

  **LINK DEL VIDEO**
  https://utpl-my.sharepoint.com/:v:/g/personal/dvcobos1_utpl_edu_ec/IQCdJy5GImXnSaJMdrEbIFgOAadxXI_9ndj9sjdkclYuFuQ?e=AYsfCa

# **1. Descripción del proyecto**
El proyecto consistió en implementar un entorno de procesamiento
distribuido con Apache Spark y Apache Zeppelin para analizar el archivo
Billionaires Statistics Dataset. Además del análisis de datos, se
realizó la conexión de un nodo Master con dos nodos Worker ubicados en
computadoras diferentes dentro de la misma red local.

El dataset reúne información personal, económica y geográfica de
personas multimillonarias, incluyendo el puesto en el ranking, la
fortuna final, la categoría empresarial, el país, la edad, el género, el
origen de la fortuna y varios indicadores macroeconómicos.


| **Indicador**          | **Resultado** | **Interpretación**                             |
|------------------------|---------------|------------------------------------------------|
| Filas                  | 2.640         | Registros analizados                           |
| Columnas               | 35            | Variables personales, económicas y geográficas |
| Tamaño aproximado      | 661,9 KB      | Archivo pequeño para un clúster distribuido    |
| Países con información | 78            | Cobertura internacional                        |
| Categorías económicas  | 18            | Sectores empresariales diferentes              |
| Duplicados completos   | 0             | No existen filas idénticas completas           |

# **2. Arquitectura del clúster**
En este caso se muestra un clúster Spark Standalone formado por
tres computadoras: una computadora Master y dos computadoras Worker. Los
tres equipos se comunicaron mediante direcciones de la red
192.168.100.x.

<table>
<colgroup>
<col style="width: 50%" />
<col style="width: 50%" />
</colgroup>
<thead>
<tr class="header">
<th colspan="2"><strong>COMPUTADORA DE DANNY<br />
Nodo Master: spark://192.168.100.98:7077<br />
Apache Spark Master + Apache Zeppelin</strong></th>
</tr>
</thead>
<tbody>
<tr class="odd">
<td colspan="2"><strong>↓ Red local compartida 192.168.100.x
↓</strong></td>
</tr>
<tr class="even">
<td><strong>COMPUTADORA WORKER<br />
Nayeli<br />
Uno de los dos nodos conectados</strong></td>
<td><strong>COMPUTADORA WORKER<br />
Valeria<br />
Uno de los dos nodos conectados</strong></td>
</tr>
</tbody>
</table>

En la interfaz del Master aparecen dos Workers en estado ALIVE con las
direcciones 192.168.100.97:39375 y 192.168.100.89:34253. En conjunto,
los Workers aportan 4 núcleos y 3,8 GiB de memoria.

# **3. Versiones y configuración comprobadas**

| **Componente**  | **Versión o valor** | **Evidencia**                   | **Observación**                            |
|-----------------|---------------------|---------------------------------|--------------------------------------------|
| Apache Spark    | 3.5.6               | Terminal y Spark Master UI      | Misma versión observada en el entorno      |
| Scala           | 2.12.18             | Salida de spark-shell --version | Versión usada por Spark 3.5.6              |
| Java / JDK      | OpenJDK 17.0.19     | Salida de spark-shell --version | Entorno de ejecución                       |
| Spark Master    | 192.168.100.98:7077 | Spark Master UI                 | Computadora de Danny                       |
| Workers         | 2 ALIVE             | Spark Master UI                 | Computadoras de Nayeli y Valeria           |
| Apache Zeppelin |  | Notebook zeppelin               | |

# **4. Reparto del trabajo por integrante**

El trabajo se distribuyó de acuerdo con la función que cumplió cada
computadora dentro del clúster y con las actividades de análisis y
documentación realizadas por el grupo.

| **Integrante** | **Responsabilidad principal**            | **Actividades realizadas**                                                                                                                                                                                                       |
|----------------|------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Danny          | Nodo Master y Apache Zeppelin            | Configuró el Spark Master en 192.168.100.98:7077; habilitó el entorno de Zeppelin; ejecutó la prueba sc.parallelize(1 to 100).count(); coordinó la conexión de los dos Workers y verificó la aplicación distribuida.             |
| Nayeli         | Nodo Worker y verificación de conexión   | Configuró uno de los nodos Worker; comprobó el acceso a la interfaz del Master; verificó que los Workers aparecieran ALIVE; colaboró en las pruebas de red, ejecución y recopilación de evidencias.                              |
| Valeria        | Nodo Worker, análisis de datos e informe | Configuró uno de los nodos Worker; participó en la instalación y actualización de Spark 3.5.6; conectó el Worker al Master; cargó y analizó el dataset de multimillonarios; organizó resultados, gráficos y documentación final. |

# **5. Proceso de instalación y conexión**

1.  Verificar la dirección IP de cada computadora o máquina Ubuntu
    mediante hostname -I.

2.  Eliminar la instalación anterior de Spark 4.1.2 y descargar Apache
    Spark 3.5.6 desde el archivo oficial de Apache.

3.  Descomprimir Spark, moverlo a /opt/spark y configurar las variables
    JAVA_HOME, SPARK_HOME y PATH.

4.  Comprobar la instalación con spark-shell --version. La evidencia
    muestra Spark 3.5.6, Scala 2.12.18 y OpenJDK 17.0.19.

5.  Crear y editar /opt/spark/conf/spark-env.sh para establecer la
    configuración de red necesaria.

6.  Iniciar el Master en la computadora de Danny y usar la dirección
    spark://192.168.100.98:7077.

    Master
    <img width="1600" height="909" alt="WhatsApp Image 2026-07-22 at 10 39 42 PM" src="https://github.com/user-attachments/assets/9f1a9a3c-dfbe-498e-92e3-7cd2e66a29aa" />
    
    <img width="624" height="533" alt="image" src="https://github.com/user-attachments/assets/7cabdce0-3c8e-4401-9868-79e946c759b3" />
    
    <img width="975" height="226" alt="image" src="https://github.com/user-attachments/assets/3f14ee4e-5430-4526-8177-4483c7693262" />


7.  Iniciar cada Worker con start-worker.sh spark://192.168.100.98:7077.

    COMPUTADORA Nayeli

    <img width="975" height="407" alt="image" src="https://github.com/user-attachments/assets/cf45c724-d1c1-417f-9f28-e2baddefa7d0" />
    
    COMPUTADORA Vale

    <img width="668" height="323" alt="image" src="https://github.com/user-attachments/assets/07060179-4b75-4f23-905e-bcff6ed7625e" />


8.  Configurar el intérprete de Zeppelin para utilizar el Master del
    clúster.


9.  Ejecutar una prueba básica con sc.parallelize(1 to 100).count() y
    verificar que el resultado sea 100.

<img width="661" height="304" alt="image" src="https://github.com/user-attachments/assets/4f9523be-482b-46f2-af07-abd7cdb635b9" />


10. Cargar el archivo CSV, realizar la limpieza, ejecutar consultas y
    crear gráficos.
    
    <img width="1600" height="752" alt="WhatsApp Image 2026-07-22 at 10 38 35 PM" src="https://github.com/user-attachments/assets/dc78adbd-3886-46c8-a704-b945effe4656" />
<img width="1600" height="760" alt="WhatsApp Image 2026-07-22 at 10 38 58 PM" src="https://github.com/user-attachments/assets/ebede13c-0b62-4ba5-b6e6-ae2991575ce7" />
<img width="1600" height="786" alt="WhatsApp Image 2026-07-22 at 10 39 16 PM" src="https://github.com/user-attachments/assets/41cfab10-b8db-4f8e-885e-27f080b5b112" />



 <img width="1600" height="752" alt="WhatsApp Image 2026-07-22 at 22 38 35" src="https://github.com/user-attachments/assets/35f83b2c-2621-46d0-97f8-fddcd2b202fa" />





 <img width="1600" height="760" alt="WhatsApp Image 2026-07-22 at 22 38 58" src="https://github.com/user-attachments/assets/d12bb0ca-06d9-4ee0-ac76-96a492e9a7ae" />




 <img width="1600" height="786" alt="WhatsApp Image 2026-07-22 at 22 39 16" src="https://github.com/user-attachments/assets/96a4a8c4-580e-4758-ad1e-37c9b53cba6b" />


   


# **6. Problemas encontrados y soluciones aplicadas**

## **6.1. Cambio de versión de Apache Spark**

Anteriormente tuvimos varios problemas con la instalacion y configuarion, en este caso en las capturas se puede ver que eliminamos una versión fue eliminadade spark ya que no nos funcionaba esta versión fue eliminada y se descargó Spark 3.5.6. Después de
la instalación, spark-shell --version onfirmó que todos los componentes
principales funcionaban con Spark 3.5.6, Scala 2.12.18 y Java 17.0.19.

**Solución aplicada: eliminar /opt/spark, descargar
spark-3.5.6-bin-hadoop3.tgz, descomprimir el archivo, mover la carpeta a
/opt/spark y recargar las variables del archivo ~/.bashrc.**

## **6.2. Advertencia de dirección loopback**

Al ejecutar Spark apareció la advertencia de que el hostname
spark-worker3 resolvía a 127.0.1.1 y Spark seleccionaba la interfaz eth0
con la dirección 172.30.187.85. Sin embargo, la comunicación del clúster
debía utilizar la dirección real de la red 192.168.100.x.

**Solución aplicada: comprobar las interfaces con hostname -I, crear
spark-env.sh a partir de la plantilla, editar la configuración de red y
levantar el Worker apuntando explícitamente a
spark://192.168.100.98:7077.**

# **7. Análisis del Billionaires Statistics Dataset**

## **7.1. Calidad y preparación de los datos**

No se encontraron filas completamente duplicadas, varias columnas presentan
valores nulos porque cierta información, como el cargo, la organización
o la región de residencia, no está disponible para todos los registros.

| **Columna**          | **Nulos** | **Porcentaje** | **Interpretación**                             |
|----------------------|-----------|----------------|------------------------------------------------|
| organization         | 2.315     | 87,7 %         | Campo mayoritariamente vacío                   |
| title                | 2.301     | 87,2 %         | Muchos registros no incluyen cargo             |
| residenceStateRegion | 1.893     | 71,7 %         | Información regional incompleta                |
| state                | 1.887     | 71,5 %         | Disponible principalmente para ciertos países  |
| cpi_country          | 184       | 7,0 %          | Faltan datos macroeconómicos en algunos países |
| age                  | 65        | 2,5 %          | Existen registros sin edad informada           |

## **7.2. Estadísticas descriptivas**

- Edad promedio: 65,14 años; mediana: 65; mínimo: 18; máximo: 101.

- Suma de finalWorth: 12.206.800; promedio: 4.623,79; mediana: 2.300;
  máximo: 211.000.

- Género: 2.303 registros masculinos y 337 femeninos.

- Origen de la fortuna: 1.812 casos selfMade = True y 828 casos False.

- Correlación entre edad y finalWorth: 0,067, lo que indica una relación
  lineal muy débil.

## **7.3. Países y categorías principales**

| **Posición** | **País**       | **Cantidad** |
|--------------|----------------|--------------|
| 1            | United States  | 754          |
| 2            | China          | 523          |
| 3            | India          | 157          |
| 4            | Germany        | 102          |
| 5            | United Kingdom | 82           |
| 6            | Russia         | 79           |
| 7            | Switzerland    | 78           |
| 8            | Hong Kong      | 68           |
| 9            | Italy          | 55           |
| 10           | Singapore      | 46           |

| **Posición** | **Categoría**         | **Fortuna total** |
|--------------|-----------------------|-------------------|
| 1            | Technology            | 1.877.900         |
| 2            | Fashion & Retail      | 1.698.800         |
| 3            | Finance & Investments | 1.605.100         |
| 4            | Manufacturing         | 1.019.000         |
| 5            | Food & Beverage       | 957.100           |
| 6            | Diversified           | 905.200           |
| 7            | Real Estate           | 651.400           |
| 8            | Healthcare            | 602.900           |
| 9            | Automotive            | 525.200           |
| 10           | Energy                | 453.100           |

## **8.4. Personas con mayor fortuna registrada**

| **Rank** | **Persona**               | **finalWorth** | **País**      | **Categoría**         |
|----------|---------------------------|----------------|---------------|-----------------------|
| 1        | Bernard Arnault & family  | 211.000        | France        | Fashion & Retail      |
| 2        | Elon Musk                 | 180.000        | United States | Automotive            |
| 3        | Jeff Bezos                | 114.000        | United States | Technology            |
| 4        | Larry Ellison             | 107.000        | United States | Technology            |
| 5        | Warren Buffett            | 106.000        | United States | Finance & Investments |
| 6        | Bill Gates                | 104.000        | United States | Technology            |
| 7        | Michael Bloomberg         | 94.500         | United States | Media & Entertainment |
| 8        | Carlos Slim Helú & family | 93.000         | Mexico        | Telecom               |
| 9        | Mukesh Ambani             | 83.400         | India         | Diversified           |
| 10       | Steve Ballmer             | 80.700         | United States | Technology            |


# **10. Aprendizajes y buenas prácticas**

- Mantener la misma versión de Spark en todos los nodos del clúster.

- Comprobar que las direcciones usadas pertenecen a la misma red y son
  alcanzables entre los equipos.

- Revisar las advertencias de loopback y fijar la IP correcta cuando
  Spark selecciona una interfaz no adecuada.

- Verificar el estado ALIVE de los Workers antes de ejecutar el
  análisis.

- Comprobar en la Spark Master UI que exista una aplicación RUNNING y
  que utilice recursos de más de un Worker.

- Diferenciar con claridad los resultados reales del dataset de las
  pruebas artificiales de escalabilidad.

- Documentar cada comando, error y solución para que el proyecto sea
  reproducible.

# **11. Herramientas utilizadas**

| **Herramienta**                     | **Uso en el proyecto**                                                                |
|-------------------------------------|---------------------------------------------------------------------------------------|
| Apache Spark 3.5.6                  | Procesamiento distribuido, limpieza, agrupamientos, correlaciones y pruebas de carga. |
| Apache Zeppelin                     | Notebook para ejecutar Scala y revisar resultados.                                    |
| OpenJDK 17.0.19                     | Entorno de ejecución de Spark.                                                        |
| Scala 2.12.18                       | Lenguaje utilizado por el intérprete de Spark.                                        |
| Ubuntu                              | Sistema utilizado en los nodos mostrados en la evidencia.                             |
| Spark Master UI                     | Comprobación de Workers, núcleos, memoria y aplicaciones.                             |
| Billionaires Statistics Dataset.csv | Fuente de los 2.640 registros analizados.                                             |

# **12. Conclusión**

El proyecto permitió construir y comprobar un clúster Apache Spark
Standalone formado por una computadora Master y dos Workers conectados
mediante la red local. El Master se ejecutó en la computadora de Danny
con la dirección spark://192.168.100.98:7077, mientras que las
computadoras de Nayeli y Valeria aportaron los dos nodos Worker. La
interfaz de Spark confirmó que ambos Workers se encontraban ALIVE y que
una aplicación distribuida utilizaba los recursos disponibles.

Sobre este entorno se preparó el análisis del Billionaires Statistics
Dataset, compuesto por 2.640 registros y 35 columnas. Los resultados
muestran que Estados Unidos y China concentran la mayor cantidad de
registros; Technology, Fashion & Retail y Finance & Investments reúnen
los mayores valores acumulados de finalWorth; y la relación lineal entre
edad y fortuna es muy débil. Aunque el archivo es pequeño, el proyecto
demuestra correctamente la instalación, conexión, ejecución y
verificación de un clúster Spark real, además de un flujo reproducible
de análisis de datos mediante Zeppelin.



