package com.kkanime

import android.content.Context
import com.lagradost.cloudstream3.plugins.CloudstreamPlugin
import com.lagradost.cloudstream3.plugins.Plugin

@CloudstreamPlugin
class KKAnimePlugin : Plugin() {
    override fun load(context: Context) {
        registerMainAPI(KKAnimeProvider())
    }
}
