# WPM 1-meter spatial resolution
<p align="center">
  <img src="https://img.shields.io/badge/License-GPLv3-blue" />
  <img src="https://img.shields.io/badge/Lifecycle-maturing-green.svg" />
  <img src="https://img.shields.io/badge/Python-3.11.9-3776AB?logo=python&logoColor=white" />
</p>

<img src="icons/icon.png" alt="wpm" align="right" height="200" width="200"/>

<p>O método de registro, restauração e fusão implementado por Laércio Massaru Namikawa foi uma adaptação à metodologia de restauração de Fonseca et al. (1993), utilizando o software TerraLib Command-Line Tools (TCLT), de Emiliano Ferreira Castejon.</p>

<p>O plugin é uma ferramenta destinada à geração de imagens do satélite CBERS-4A/WPM com resolução espacial de 1 metro – cuja fusão original possui 2 metros de resolução – a partir do SpatioTemporal Asset Catalog (STAC) do projeto Brazil Data Cube (INPE).</p>

## Instalação das dependências

Leia as instruções completas em [MANUAL.md](MANUAL.md). O plugin foi desenvolvido para a versão 3.44 do QGIS, instale as dependências via OSGeo4W:

``` sh
python -m pip install --upgrade pip
python -m pip install numpy requests pyproj geopandas rasterio shapely psutil
```

Antes de executar o processamento, baixe o `tclt_develop-terralib-release-win64.exe` da pasta [auxiliary](https://github.com/migualex/cbers-wpm-1m/tree/main/auxiliary). Ele é um arquivo autoextraível: ao executá-lo, escolha a pasta de destino (ex.: `C:\TCLT`) e será criada a pasta `tclt_install`, com o executável `tclt_exe.exe` dentro (ex.: `C:\TCLT\tclt_install\tclt_exe.exe`). O caminho desse executável é informado no plugin, na aba Processamento (passo 3.2).

## Versão em linha de comando (BDC-Lab)

A pasta [python](python) tem o mesmo processamento em um script de linha de comando para Linux, usado no BDC-Lab. Além das imagens por cena, ele gera o mosaico de um tile inteiro do Brazil Data Cube em torno de uma data de interesse, escolhendo as cenas pela data e pela cobertura de nuvens, alinhando as datas entre si e cortando o resultado no limite do tile. Instalação, uso e metodologia estão em [python/README.md](python/README.md).

## Referências

Fonseca, L. M. G., Prasad, G. S. S. D., & Mascarenhas, N. D. A. (1993).
Combined interpolation-restoration of Landsat images through FIR filter design techniques.
International Journal of Remote Sensing, 14(13), 2547–2561.

Wright, N., Duncan, J. M. A., Callow, J. N., Thompson, S. E., & George, R. J. (2025).
Training sensor-agnostic deep learning models for remote sensing: Achieving state-of-the-art cloud and cloud shadow identification with OmniCloudMask.
Remote Sensing of Environment, 322, 114694.

## Licença

Este projeto é distribuído sob a licença GNU General Public License v3.0.

Você é livre para usar, estudar, modificar e distribuir este software, desde 
que mantenha os avisos de copyright e a licença original em qualquer cópia 
ou trabalho derivado, conforme exigido pela GPL-3.0.
