# kubernetes-paralel-poc
This is a POC for Kuberenetes job paralelism. 

Para rodar tudo usando apenas recursos nativos do Kubernetes, a solução mais limpa é usar um único Indexed Job combinado com um initContainer usando uma trava atômica (mkdir) em um PersistentVolumeClaim (ReadWriteMany).
Como o comando mkdir em sistemas de arquivos compartilhados é atômico, apenas o primeiro Pod que executar esse comando ganha o direito de rodar o pré-cálculo (preparar.py), enquanto todos os outros aguardam o arquivo ficar pronto antes de liberar o container principal.

1. Volume Compartilhado (pvc.yaml)

Você precisará de um volume com ReadWriteMany (RWX) para que todos os Pods leiam e escrevam na mesma pasta simultaneamente (ex: NFS, CephFS, EFS, Azure Files, ou hostPath se estiver testando em um cluster local de nó único como Minikube/Kind).
yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: tecelao-dados-pvc
spec:
  accessModes:
    - ReadWriteMany
  resources:
    requests:
      storage: 1Gi

Use o código com cuidado.

2. ConfigMap com os Scripts (scripts-configmap.yaml)

Coloque tanto o script de pré-cálculo quanto o script do worker em um ConfigMap (ou embuta na sua imagem Docker).
yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: tecelao-scripts
data:
  preparar.py: |
    import os
    import numpy as np
    from PIL import Image
    from skimage.draw import line

    num_pregos = int(os.environ.get("TOTAL_PREGOS", 144))

    # Certifique-se de que /dados/entrada.png já esteja no PVC antes de rodar
    img = Image.open("/dados/entrada.png").convert("L").resize((500, 500))
    matriz_img = 255.0 - np.array(img, dtype=np.float32)

    centro = matriz_img.shape[0] // 2
    raio = centro - 2
    angulos = np.linspace(0, 2 * np.pi, num_pregos, endpoint=False)
    pregos = [
        (int(centro + raio * np.cos(a)), int(centro + raio * np.sin(a)))
        for a in angulos
    ]

    linhas_cache = {}
    for i in range(num_pregos):
        for j in range(i + 1, num_pregos):
            x0, y0 = pregos[i]
            x1, y1 = pregos[j]
            rr, cc = line(y0, x0, y1, x1)
            linhas_cache[f"{i}_{j}"] = np.ravel_multi_index((rr, cc), matriz_img.shape)

    # Salva em arquivo temporário e renomeia (operação atômica para evitar leitura incompleta)
    np.savez_compressed("/dados/mapa_temp.npz", matriz=matriz_img, **linhas_cache)
    os.rename("/dados/mapa_temp.npz", "/dados/mapa_precalculado.npz")
    print("Pré-cálculo concluído com sucesso!")

  worker.py: |
    import os
    import json
    import numpy as np

    pod_index = int(os.environ.get("JOB_COMPLETION_INDEX", 0))
    total_workers = int(os.environ.get("TOTAL_WORKERS", 1))
    num_pregos = int(os.environ.get("TOTAL_PREGOS", 144))
    num_linhas = int(os.environ.get("TOTAL_LINHAS", 1080))

    dados = np.load("/dados/mapa_precalculado.npz")
    matriz_plana = dados["matriz"].ravel().copy()

    linhas = {}
    for i in range(num_pregos):
        for j in range(i + 1, num_pregos):
            idx = dados[f"{i}_{j}"]
            linhas[(i, j)] = idx
            linhas[(j, i)] = idx

    prego_atual = (num_pregos // total_workers) * pod_index
    sequencia_pregos = [prego_atual]
    peso_linha = 40.0

    for _ in range(num_linhas):
        melhor_prego = -1
        melhor_score = -1.0
        melhores_indices = None

        for destino in range(num_pregos):
            if destino == prego_atual:
                continue
            indices_linha = linhas[(prego_atual, destino)]
            score = np.mean(matriz_plana[indices_linha])
            if score > melhor_score:
                melhor_score = score
                melhor_prego = destino
                melhores_indices = indices_linha

        if melhor_prego == -1 or melhor_score <= 0:
            break

        matriz_plana[melhores_indices] = np.maximum(0, matriz_plana[melhores_indices] - peso_linha)
        prego_atual = melhor_prego
        sequencia_pregos.append(prego_atual)

    erro_final = float(np.sum(matriz_plana))
    with open(f"/dados/resultado_pod_{pod_index}.json", "w") as f:
        json.dump({
            "pod_index": pod_index,
            "prego_inicial": sequencia_pregos[0],
            "erro": erro_final,
            "sequencia": sequencia_pregos
        }, f)
    print(f"Pod {pod_index} finalizado! Erro residual: {erro_final:.2f}")

Use o código com cuidado.

3. Indexed Job com Trava Nativa (job-tecelao.yaml)

Aqui está a mágica:
• O initContainer tenta criar a pasta /dados/lock.
• Quem consegue criar: Roda o preparar.py uma única vez.
• Quem não consegue criar: Fica em um loop while [ ! -f /dados/mapa_precalculado.npz ] aguardando o arquivo aparecer.
• Assim que o arquivo existe, todos os initContainers terminam juntos e os containers principais (worker) iniciam o processamento paralelo.
yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: algoritmo-tecelao
spec:
  completions: 6
  parallelism: 6
  completionMode: Indexed
  template:
    spec:
      restartPolicy: OnFailure
      # 1. Etapa de Preparação (apenas 1 Pod executa, os outros aguardam)
      initContainers:
      - name: pre-calculo
        image: python:3.11-slim
        env:
        - name: TOTAL_PREGOS
          value: "144"
        command: ["/bin/sh", "-c"]
        args:
          - |
            if [ ! -f /dados/mapa_precalculado.npz ]; then
              if mkdir /dados/lock 2>/dev/null; then
                echo "Ganhei a trava! Calculando ângulos e linhas..."
                pip install --no-cache-dir numpy pillow scikit-image
                python /scripts/preparar.py
              else
                echo "Outro Pod já está calculando. Aguardando..."
                while [ ! -f /dados/mapa_precalculado.npz ]; do
                  sleep 2
                done
              fi
            fi
            echo "Mapa pronto! Iniciando worker..."
        volumeMounts:
        - name: dados-compartilhados
          mountPath: /dados
        - name: scripts-volume
          mountPath: /scripts

      # 2. Etapa Paralela (todos os 6 Pods rodam ao mesmo tempo)
      containers:
      - name: worker
        image: python:3.11-slim
        env:
        - name: TOTAL_PREGOS
          value: "144"
        - name: TOTAL_LINHAS
          value: "1080"
        - name: TOTAL_WORKERS
          value: "6"
        command: ["/bin/sh", "-c"]
        args:
          - |
            pip install --no-cache-dir numpy
            python /scripts/worker.py
        volumeMounts:
        - name: dados-compartilhados
          mountPath: /dados
        - name: scripts-volume
          mountPath: /scripts

      volumes:
      - name: dados-compartilhados
        persistentVolumeClaim:
          claimName: tecelao-dados-pvc
      - name: scripts-volume
        configMap:
          name: tecelao-scripts

Use o código com cuidado.

Como executar e validar

1. Suba os recursos:bash
``` bash
kubectl apply -f pvc.yaml
kubectl apply -f scripts-configmap.yaml
```
Use o código com cuidado.
2. Copie a imagem de entrada para o PVC (você pode usar um Pod temporário ou copiar direto se for hostPath):bash
``` bash
kubectl run temp-copy --image=busybox --restart=Never --overrides='{"spec":{"containers":[{"name":"c","image":"busybox","command":["sleep","3600"],"volumeMounts":[{"name":"v","mountPath":"/dados"}]}],"volumes":[{"name":"v","persistentVolumeClaim":{"claimName":"tecelao-dados-pvc"}}]}}'
kubectl cp ./sua_imagem.png temp-copy:/dados/entrada.png
kubectl delete pod temp-copy
```
Use o código com cuidado.
3. Dispare o Job:bash
``` bash
kubectl apply -f job-tecelao.yaml
Use o código com cuidado.
4. Acompanhe o progresso:bash
``` bash
kubectl get pods -l job-name=algoritmo-tecelao -w
```
Use o código com cuidado.
Dica de produção: Em vez de rodar pip install toda vez que um Pod sobe, crie um Dockerfile simples instalando numpy, pillow e scikit-image uma única vez. Isso reduz o tempo de inicialização de cada Pod de ~20 segundos para menos de 1 segundo.

``` bash
# 1. Atualiza o ConfigMap e inicia os workers paralelos
kubectl apply -f scripts-configmap.yaml
kubectl apply -f job-tecelao.yaml

# 2. Aguarda todos os 6 workers terminarem (timeout de 10 minutos)
kubectl wait --for=condition=complete --timeout=600s job/algoritmo-tecelao

# 3. Dispara o Job final de consolidação e aguarda terminar
kubectl apply -f job-consolidar.yaml
kubectl wait --for=condition=complete --timeout=120s job/consolidar-tecelao

# 4. Copia a imagem final e a lista vencedora do PVC para a sua máquina
POD_FINAL=$(kubectl get pods -l job-name=consolidar-tecelao -o jsonpath='{.items[0].metadata.name}')
kubectl cp "$POD_FINAL":/dados/quadro_final.png ./quadro_final.png
kubectl cp "$POD_FINAL":/dados/vencedor.json ./vencedor.json

```
