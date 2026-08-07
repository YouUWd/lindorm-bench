#!/bin/bash
# ===================================================================
#  Lindorm 数据迁移服务 Docker 一键构建与运行脚本
# ===================================================================

CDIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
cd "$CDIR"

IMAGE_NAME="lindorm-migration:latest"
CONTAINER_NAME="lindorm-migration"

echo "================================================="
echo " 🐳 正在构建 Docker 镜像 [$IMAGE_NAME] ..."
echo "================================================="

docker build -t $IMAGE_NAME .

if [ $? -ne 0 ]; then
    echo " ❌ 镜像构建失败，请检查构建日志。"
    exit 1
fi

echo " 🛑 停止并清理旧容器 (如果存在) ..."
docker stop $CONTAINER_NAME 2>/dev/null
docker rm $CONTAINER_NAME 2>/dev/null

echo "================================================="
echo " 🚀 正在启动迁移容器 [$CONTAINER_NAME] ..."
echo "================================================="

# 创建物理日志目录
mkdir -p "$CDIR/logs"

# 外部配置文件挂载判定
VOL_PARAM="-v $CDIR/logs:/app/logs"
if [ -f "$CDIR/application-prod.yml" ]; then
    VOL_PARAM="$VOL_PARAM -v $CDIR/application-prod.yml:/app/application-prod.yml"
    echo " 💡 检测到外部 application-prod.yml，已挂载至容器。"
fi

# 启动容器 (开启 --net=host 直连宿主机 MySQL 3306 端口)
docker run -d \
  --name $CONTAINER_NAME \
  --net=host \
  --restart=no \
  -e SPRING_PROFILES_ACTIVE="${SPRING_PROFILES_ACTIVE:-prod}" \
  -e PRODUCERS="${PRODUCERS:-16}" \
  -e CONSUMERS="${CONSUMERS:-32}" \
  $VOL_PARAM \
  $IMAGE_NAME

if [ $? -eq 0 ]; then
    echo " ✅ 容器启动成功！"
    echo " 📜 实时查看日志指令: docker logs -f $CONTAINER_NAME"
    echo "================================================="
else
    echo " ❌ 容器启动失败！"
    exit 1
fi
