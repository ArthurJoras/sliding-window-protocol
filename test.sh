#!/bin/bash
# Script de teste para o protocolo Janelas Deslizantes

echo "==================================="
echo "Teste - Protocolo Janelas Deslizantes"
echo "==================================="

# Compila os programas
echo ""
echo "[1/4] Compilando..."
make clean
make

if [ $? -ne 0 ]; then
    echo "Erro na compilação!"
    exit 1
fi

echo ""
echo "[2/4] Compilação concluída com sucesso!"

# Inicia o servidor em background
echo ""
echo "[3/4] Iniciando servidor..."
./server &
SERVER_PID=$!
sleep 1

# Envia arquivos de teste
echo ""
echo "[4/4] Enviando arquivos de teste..."
echo ""

if [ -f "files_to_send/teste.txt" ]; then
    echo ">>> Enviando teste.txt..."
    ./client files_to_send/teste.txt
    sleep 1
fi

if [ -f "files_to_send/teste2.txt" ]; then
    echo ""
    echo ">>> Enviando teste2.txt..."
    ./client files_to_send/teste2.txt
    sleep 1
fi

if [ -f "files_to_send/large_file_2.txt" ]; then
    echo ""
    echo ">>> Enviando large_file_2.txt..."
    ./client files_to_send/large_file_2.txt
    sleep 1
fi

echo ""
echo "==================================="
echo "Testes concluídos!"
echo "==================================="
echo ""
echo "Arquivos recebidos em: received_files/"
ls -lh received_files/

# Encerra o servidor
echo ""
echo "Encerrando servidor..."
kill $SERVER_PID

echo "Finalizado!"
