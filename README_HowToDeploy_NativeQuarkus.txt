sudo apt-get update; sudo apt-get upgrade -y; sudo apt-get install zip unzip make -y

sudo apt install build-essential zlib1g-dev -y
sudo apt-get install maven -y

curl -s "https://get.sdkman.io" | bash
source "/home/yoseph_nandana_redis_com/.sdkman/bin/sdkman-init.sh"
sdk install java 23.1.5.r21-mandrel

zip -d datamon.zip "*.DS_Store" "*/.DS_Store"
zip -d datamon.zip "__MACOSX*" "*/__MACOSX*"
zip -d datamon.zip "\.claude" "\.claude/*" "*/\.claude/*" "*/\.claude"
unzip datamon.zip


cd datamon
mvn clean package -Dquarkus.package.type=native






