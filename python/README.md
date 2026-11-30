# WPM 1 m no BDC-Lab (linha de comando)

O `wpm_download.py` é a versão em linha de comando do processamento do plugin, usada no BDC-Lab (Linux). As imagens CBERS-4A/WPM de 1 m são geradas pelo mesmo método: restauração, registro e fusão PCA com o TerraLib Command-Line Tools (TCLT). Para um tile do Brazil Data Cube, o script combina cenas de várias datas próximas a uma data de interesse em um único mosaico, com menor cobertura de nuvens, alinhado entre as datas e recortado no limite do tile.

## 1. Arquivos

| Arquivo | Onde colocar |
| --- | --- |
| [`../auxiliary/tclt_develop-terralib-release-ubuntu2404.zip`](../auxiliary) (TCLT) | Descompactar em `/home/jovyan` (cria `/home/jovyan/tclt`) |
| `tclt_runtime_ubuntu2404.tar.xz` | `/home/jovyan/`, sem descompactar (o script descompacta no primeiro `check`) |
| `wpm_download.py` | `/home/jovyan/` |

```bash
cd ~
unzip tclt_develop-terralib-release-ubuntu2404.zip -d ~
ls ~/tclt        # bin include lib share
```

O pacote de runtime traz as bibliotecas do Ubuntu 24.04 (glibc 2.38 e outras) exigidas pelo TCLT. Elas são carregadas apenas pelo TCLT e não alteram o sistema.

## 2. Ambiente Python

Versões testadas, com Python 3.11:

| Pacote | Versão | Observação |
| --- | --- | --- |
| numpy | 2.4 | |
| scipy | 1.17 | |
| rasterio | 1.4 | GDAL com o driver JP2OpenJPEG |
| geopandas | 1.1 | |
| shapely | 2.1 | |
| requests | 2.34 | |
| omnicloudmask | 1.7 | Máscara de nuvem. Opcional: sem ele, use `CLOUD_MASK = "toa"` |
| torch | 2.x | Exigido pelo omnicloudmask. Usa a GPU (CUDA) quando disponível |

```bash
conda create -n wpm -c conda-forge python=3.11 numpy scipy rasterio geopandas shapely requests
conda activate wpm
pip install omnicloudmask
```

## 3. Configuração

Edite apenas o bloco `CONFIGURATION` no início do `wpm_download.py`, sempre com caminhos completos (`/home/jovyan/...`).

| Variável | Descrição |
| --- | --- |
| `OUTPUT_DIR` | Mosaicos e mapas de datas |
| `TEMP_DIR` | Arquivos de trabalho, apagados ao final |
| `LOG_DIR` | Um log por imagem |
| `CLOUD_DIR` | Máscaras de nuvem e planos dos mosaicos, reaproveitados entre execuções |
| `BDC_TILES` | Opção 1: lista de tiles `hhhvvv` da grade `BDC_GRID`, processados em sequência |
| `ROI_FILE` | Opção 2: polígono (`.gpkg`, `.shp`, `.geojson`) |
| `ROI_LAT`, `ROI_LON`, `ROI_SIZE_KM` | Opção 3: quadrado de 10 a 40 km centrado em um ponto |
| `MOSAIC_DATE` | Data de interesse do mosaico (`AAAA-MM-DD`), por exemplo a data do cubo Sentinel-2 usado na interpretação |
| `MOSAIC_SIDE` | `"before"` (imagens até a data), `"after"` ou `"both"` |
| `MOSAIC_SEARCH_DAYS` | Distância máxima, em dias, entre uma imagem e a data de interesse |
| `MOSAIC_CLOUD_DAYS` | Distância máxima, em dias, para que uma imagem sem nuvem substitua uma área nublada de outra mais próxima da data |
| `SKIP_DONE_TILES` | Pula os tiles que já têm mosaico em `OUTPUT_DIR`, o que permite retomar uma lista interrompida |
| `OUTPUT_FORMAT` | `"JP2"` (sem perda) ou `"TIFF"` |
| `OUTPUT_CRS` | `None` (UTM da cena), um EPSG como `"EPSG:4674"`, ou `"BDC"` (Albers da grade BDC, com os pixels alinhados à grade) |

CPUs, memória e disco são detectados automaticamente, respeitando os limites do contêiner. Para restringir o uso, defina `MAX_CPUS`, `MAX_RAM_GB` ou `PARALLEL_JOBS`.

## 4. Execução

```bash
conda activate wpm
python ~/wpm_download.py check      # bibliotecas, TCLT, recursos e rede; deve terminar em "RESULT: ready"
python ~/wpm_download.py search     # lista as cenas da região; miniaturas em TEMP_DIR/thumbnails
python ~/wpm_download.py clouds     # apenas máscaras de nuvem e planos dos mosaicos (sem TCLT)
python ~/wpm_download.py process    # processa os tiles de BDC_TILES
python ~/wpm_download.py process --tile 020025 --date 2026-07-28   # um tile e uma data, sem editar o script
```

O `clouds` pode ser executado antes, em uma sessão com GPU, a cerca de 15 s por cena (na CPU, cerca de 5 min). O `process` reaproveita as máscaras gravadas em `CLOUD_DIR`.

Listas longas podem rodar em segundo plano:

```bash
nohup python ~/wpm_download.py process > ~/wpm_run.txt 2>&1 &
tail -f ~/wpm_run.txt
```

No BDC-Lab (48 vCPUs, 180 GB de RAM), cada tile BDC_SM (105,6 km) leva cerca de 40 min, incluindo o download.

## 5. Metodologia

### 5.1 Dados

As cenas são obtidas da coleção `CB4A-WPM-L4-DN-1` no STAC do Brazil Data Cube (`https://data.inpe.br/bdc/stac/v1/`). As cinco bandas do WPM são lidas diretamente dos COGs, somente na área de interesse:

| Banda | Faixa | Resolução |
| --- | --- | --- |
| BAND0 | Pancromática | 2 m |
| BAND1 | Azul | 8 m |
| BAND2 | Verde | 8 m |
| BAND3 | Vermelho | 8 m |
| BAND4 | Infravermelho próximo | 8 m |

### 5.2 Plano do mosaico

Uma passagem do WPM tem cerca de 92 km de largura e não cobre sozinha um tile de 105,6 km; além disso, dificilmente uma única data está livre de nuvens no tile inteiro. Por isso, antes do processamento, o script define qual data compõe cada parte do tile, usando uma grade de análise com células de cerca de 264 m.

A área com imagem de cada cena é medida nas próprias bandas, lidas com 1 pixel a cada 64. Uma célula só é considerada coberta quando as cinco bandas têm dado, já que o início e o fim das bandas ao longo da órbita podem diferir em até 4 km.

As nuvens são identificadas com o [OmniCloudMask](https://github.com/DPIRD-DMA/OmniCloudMask), aplicado às bandas vermelho, verde e infravermelho próximo reamostradas para 32 m. O modelo separa nuvem espessa, nuvem fina e sombra. Sobre esse resultado:

- é aplicado um buffer de 300 m (`CLOUD_BUFFER_M`);
- áreas claras menores que 25 km² cercadas por nuvem são incorporadas à nuvem, pois correspondem a núcleos saturados que o modelo às vezes deixa de marcar;
- uma célula da grade de análise é considerada nublada quando ao menos 10% dela é nuvem ou sombra.

As máscaras de cada cena ficam em `CLOUD_DIR` (`<cena>_cloud.tif` e `<cena>_cloud.gpkg`). Com `CLOUD_MASK = "toa"`, a nuvem é estimada por limiares de reflectância no topo da atmosfera nas bandas azul e infravermelho próximo.

As datas são ordenadas pela distância à data de interesse (`MOSAIC_DATE`, conforme `MOSAIC_SIDE`). Cada parte do tile recebe a data mais próxima que tem imagem naquele local, e datas mais distantes entram apenas onde as anteriores não têm imagem, até completar o tile. Onde a imagem mais próxima está nublada, ela é substituída pela imagem sem nuvem mais próxima, desde que dentro de `MOSAIC_CLOUD_DAYS`. Substituições menores que `MOSAIC_MIN_PATCH_KM2` são descartadas, para não fragmentar o mosaico.

O plano é salvo em `CLOUD_DIR/<tile>_PLAN_DATES.gpkg` (colunas `date`, `days`, `scenes`, `share_pct`, `cloud_pct` e `area_km2`). Cada cena é processada apenas na parte do tile que lhe foi atribuída, com 5 km de sobreposição em relação às datas vizinhas.

### 5.3 Preparação das bandas

As bandas são recortadas na área de cada cena ou bloco. Quando a área se estende às cenas vizinhas da mesma passagem e data, elas são unidas na grade da cena principal. Em seguida, como no plugin:

- lacunas de 1 pixel são preenchidas;
- os valores são corrigidos pela elevação solar, divididos pelo cosseno do ângulo zenital (a elevação é lida do XML da cena);
- a georreferência é deslocada em 0,75 pixel.

As bandas são gravadas em float32, sem compressão, formato que o TCLT lê mais rapidamente.

### 5.4 Restauração e registro (TCLT)

O TCLT executa, para cada cena ou bloco, um grafo com quatro etapas.

1. Recorte de cada banda pelo polígono da área.
2. Restauração (`RASTER_RESTORATION`) com filtros FIR projetados a partir da resposta do sensor (Fonseca et al., 1993) e reamostragem por 2 (`SAMPLING_FACTOR_1_BY_2`). As bandas multiespectrais usam os parâmetros `CBERS_4_MUX`, bandas 5 a 8; a pancromática usa `CBERS2B_HRC`, banda 1.
3. Localização de pontos de controle (`TPLOCATOR`, algoritmo de Moravec) entre a pancromática restaurada e as bandas infravermelho próximo (BAND4) e verde (BAND2), também restauradas. São usadas janelas de 21 pixels, no máximo 1000 pontos, transformação afim e erro máximo de 10 pixels. Os pontos do infravermelho próximo também são usados no registro do vermelho e do azul. Se não houver pontos suficientes, o limiar de correlação é reduzido em etapas: 0,25, 0,15, 0,10 e 0,06.
4. Registro (`REGISTER`) com transformação afim, interpolação bilinear e saída em 2 m.

Quando um bloco não tem pontos de controle (por exemplo, quando é só água ou floresta densa), o script primeiro reaproveita os pontos que o TCLT já encontrou nos blocos vizinhos da mesma passagem (`SHARE_TIE_POINTS`). Se isso não bastar, procura pontos em uma área ampliada, que pode incluir cenas vizinhas da mesma data (`EXPAND_ON_FAIL`). Nos dois casos, a imagem continua sendo processada e recortada na área original do bloco.

### 5.5 Fusão PCA e contraste

A fusão segue o grafo do plugin:

1. as bandas infravermelho próximo, vermelho, verde e azul registradas são agrupadas;
2. a pancromática restaurada é multiplicada por 2;
3. as bandas multiespectrais são interpoladas para a grade da pancromática;
4. aplica-se a transformação por componentes principais com a matriz direta fixa do método;
5. a primeira componente é substituída pela pancromática;
6. aplica-se a transformação inversa, com os valores limitados ao intervalo 1–1023.

O RGB de 8 bits é obtido pela mesma cadeia de contraste do plugin: um realce por raiz quadrada de 0–`CONTRAST_STRETCH` (800 por padrão) para 1–1023, seguido de um realce linear de 1–1023 para 1–255.

A fusão e o contraste são calculados em Python (NumPy) e reproduzem exatamente o resultado do TCLT, incluindo a interpolação "bilinear" do TerraLib (por inverso da distância), o armazenamento em float32 entre as etapas e a ordem das somas. A equivalência foi conferida com as saídas do próprio TCLT. A mudança foi feita por desempenho: no TCLT, essas etapas ocupavam a maior parte do tempo de processamento e regravavam a imagem inteira em disco a cada passo, cerca de 25 GB por bloco. As chaves internas `FUSION_IN_TCLT` e `POSTFUSION_IN_TCLT` devolvem essas etapas ao TCLT.

### 5.6 Blocos e paralelismo

Cada cena é dividida em blocos de até 20 km (`BLOCK_SIZE_KM = None`), pois o tempo de busca de pontos de controle no TCLT cresce bem mais rápido que a área do bloco. Os blocos são processados em paralelo, conforme a CPU, a memória e o disco disponíveis, com base no consumo por pixel pancromático medido no BDC. Quando `TEMP_DIR` está em um disco de rede, os arquivos de trabalho vão para o disco local (`FAST_TEMP_DIR = "auto"`).

### 5.7 Montagem do mosaico

Todas as partes são reamostradas, por vizinho mais próximo, para a grade de pixels da cena com maior área no tile.

Em seguida, as datas são alinhadas entre si (`MOSAIC_ALIGN`). Na sobreposição sem nuvem entre cada data e as anteriores, até 120 janelas de 512 m são comparadas por correlação de fase sobre o gradiente da imagem, o que reduz o efeito das diferenças radiométricas entre datas. As medidas que diferem das vizinhas num raio de 3 km em mais de 2 pixels são descartadas. Com as demais, interpola-se um campo de deslocamento por spline de placa fina, que se anula a 8 km da sobreposição. O alinhamento altera apenas a geometria: os valores dos pixels são mantidos e não há equalização de cor entre as datas.

A data mais próxima da data de interesse fica por cima das demais. Por fim, o mosaico é recortado no limite do tile, e cada pixel é verificado para medir as áreas sem imagem e a participação de cada data.

### 5.8 Produtos

Para cada tile, em `OUTPUT_DIR`:

| Arquivo | Conteúdo |
| --- | --- |
| `CBERS_4A_WPM_<data>_MOSAIC_L4_BDC_SM_<tile>_RGB_800_8bit.jp2` | RGB de 8 bits, 1 m, no UTM da cena, em JPEG 2000 sem perda. `<data>` é a data da imagem mais próxima da data de interesse |
| `... .jp2.aux.xml` | Valor de nodata (0); deve acompanhar a imagem |
| `CBERS_4A_WPM_<data>_MOSAIC_L4_BDC_SM_<tile>_DATES.gpkg` | Um polígono por data usada no mosaico, com as colunas `date`, `days`, `scenes`, `share_pct`, `cloud_pct` e `area_km2` |
| `logs/<imagem>.log` | Configuração, plano, saída do TCLT e verificação final |
| `cloud/` | Máscaras de nuvem por cena e `<tile>_PLAN_DATES.gpkg` |

Com `GENERATE_NRGB = True`, também é gerado o produto NRGB (int16, bandas IR/R/G/B com os valores da fusão). Nas opções 2 e 3 (polígono e ponto), é gerada uma imagem por cena ou data, no formato `CBERS_4A_WPM_<data>_<órbita>_<ponto>_L4_RGB_800_8bit.jp2`.

## 6. Erros comuns

| Mensagem | Solução |
| --- | --- |
| `TCLT not found` | `TCLT_HOME = "/home/jovyan/tclt"` (caminho completo) |
| `GLIBC_2.38 ... not found` | Colocar `tclt_runtime_ubuntu2404.tar.xz` em `/home/jovyan` |
| `omnicloudmask failed` ou ausência de GPU | O modelo roda na CPU, mais devagar; outra opção é `CLOUD_MASK = "toa"` |
| `No scenes found` | Aumentar `MOSAIC_SEARCH_DAYS`, ou mudar `MOSAIC_SIDE` ou a data |
| `not enough tie points` | Área sem feições (água, por exemplo); o bloco fica vazio e o restante do tile é gerado |
| `Not enough disk in TEMP_DIR for one block` | Reduzir `BLOCK_SIZE_KM` ou apontar `TEMP_DIR` para um disco maior |
| Parte do tile distante da data (`MOSAIC_FAR_DAYS`) | Só havia imagem mais antiga naquela área; conferir no `_DATES.gpkg` |
| Apenas o `check` é executado | Faltou `search`, `clouds` ou `process` no fim do comando |
